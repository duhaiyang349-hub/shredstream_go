package shredstream

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"sync"
	"time"
)

const (
	defaultRecvBuf    = 64 * 1024 * 1024
	defaultSlotTTL    = 30 * time.Second
	defaultTxQueueLen = 4096
	defaultCleanupInt = 1 * time.Second
	maxPacketSize     = 1500
)

type ShredListener struct {
	port            int
	recvBuf         int
	slotTTL         time.Duration
	txQueueLen      int
	callbackWorkers int
	cleanupInterval time.Duration

	conn   *net.UDPConn
	cancel context.CancelFunc

	mu          sync.Mutex
	slots       map[uint64]*slotAccumulator
	lastCleanup time.Time

	onTx    func(uint64, []Transaction)
	onShred func(uint64, uint32, []byte)
}

type ListenerOption func(*ShredListener)

func WithRecvBuf(size int) ListenerOption {
	return func(l *ShredListener) {
		l.recvBuf = size
	}
}

func WithSlotTTL(ttl time.Duration) ListenerOption {
	return func(l *ShredListener) {
		l.slotTTL = ttl
	}
}

func WithTxQueueLen(size int) ListenerOption {
	return func(l *ShredListener) {
		l.txQueueLen = size
	}
}

func WithCallbackWorkers(count int) ListenerOption {
	return func(l *ShredListener) {
		if count > 0 {
			l.callbackWorkers = count
		}
	}
}

func WithCleanupInterval(interval time.Duration) ListenerOption {
	return func(l *ShredListener) {
		if interval > 0 {
			l.cleanupInterval = interval
		}
	}
}

func NewListener(port int) (*ShredListener, error) {
	return NewListenerWithOptions(port)
}

func NewListenerWithOptions(port int, opts ...ListenerOption) (*ShredListener, error) {
	l := &ShredListener{
		port:            port,
		recvBuf:         defaultRecvBuf,
		slotTTL:         defaultSlotTTL,
		txQueueLen:      defaultTxQueueLen,
		callbackWorkers: max(1, runtime.GOMAXPROCS(0)/2),
		cleanupInterval: defaultCleanupInt,
		slots:           make(map[uint64]*slotAccumulator),
		lastCleanup:     time.Now(),
	}

	for _, opt := range opts {
		opt(l)
	}

	addr := &net.UDPAddr{Port: port}
	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen udp :%d: %w", port, err)
	}
	if err := conn.SetReadBuffer(l.recvBuf); err != nil {
		conn.Close()
		return nil, fmt.Errorf("set read buffer: %w", err)
	}

	l.conn = conn
	return l, nil
}

func (l *ShredListener) OnTransactions(fn func(uint64, []Transaction)) {
	l.onTx = fn
}

func (l *ShredListener) OnShred(fn func(uint64, uint32, []byte)) {
	l.onShred = fn
}

func (l *ShredListener) Start(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	l.cancel = cancel
	defer cancel()
	defer l.conn.Close()

	txQueue := make(chan txEvent, l.txQueueLen)
	var workers sync.WaitGroup
	for i := 0; i < l.callbackWorkers; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case evt, ok := <-txQueue:
					if !ok {
						return
					}
					if l.onTx != nil && len(evt.txs) > 0 {
						l.onTx(evt.slot, evt.txs)
					}
				}
			}
		}()
	}

	buf := make([]byte, maxPacketSize)
	for {
		select {
		case <-ctx.Done():
			close(txQueue)
			workers.Wait()
			return ctx.Err()
		default:
		}

		n, err := l.conn.Read(buf)
		if err != nil {
			select {
			case <-ctx.Done():
				close(txQueue)
				workers.Wait()
				return ctx.Err()
			default:
				continue
			}
		}

		if evt, ok := l.handlePacket(buf[:n]); ok {
			select {
			case txQueue <- evt:
			case <-ctx.Done():
				close(txQueue)
				workers.Wait()
				return ctx.Err()
			}
		}
	}
}

func (l *ShredListener) Stop() {
	if l.cancel != nil {
		l.cancel()
	}
}

func (l *ShredListener) handlePacket(raw []byte) (txEvent, bool) {
	shred, err := parseShred(raw)
	if err != nil || shred == nil {
		return txEvent{}, false
	}

	if l.onShred != nil {
		payloadCopy := make([]byte, len(shred.Data))
		copy(payloadCopy, shred.Data)
		l.onShred(shred.Slot, shred.Index, payloadCopy)
	}

	l.mu.Lock()
	now := time.Now()
	if now.Sub(l.lastCleanup) >= l.cleanupInterval {
		l.evictExpiredSlots(now)
		l.lastCleanup = now
	}

	acc, ok := l.slots[shred.Slot]
	if !ok {
		acc = newSlotAccumulator(shred.Slot)
		l.slots[shred.Slot] = acc
	}

	batches, err := acc.push(shred)
	if err != nil {
		l.mu.Unlock()
		return txEvent{}, false
	}
	if acc.slotComplete && acc.lastProcessedBatchIdx != nil {
		delete(l.slots, shred.Slot)
	}
	l.mu.Unlock()

	if len(batches) == 0 {
		return txEvent{}, false
	}

	var allTxs []Transaction
	for _, batch := range batches {
		txs, err := decodeBatchTransactions(batch.data)
		if err != nil {
			continue
		}
		allTxs = append(allTxs, txs...)
	}
	if len(allTxs) == 0 {
		return txEvent{}, false
	}

	return txEvent{slot: shred.Slot, txs: allTxs}, true
}

func (l *ShredListener) evictExpiredSlots(now time.Time) {
	for slot, acc := range l.slots {
		if acc.expired(l.slotTTL, now) {
			delete(l.slots, slot)
		}
	}
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
