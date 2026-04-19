package shredstream

import (
	"fmt"
	"time"
)

type slotAccumulator struct {
	slot                  uint64
	dataShreds            map[uint32]*parsedShred
	lastProcessedBatchIdx *uint32
	createdAt             time.Time
	lastUpdateAt          time.Time
	slotComplete          bool
}

func newSlotAccumulator(slot uint64) *slotAccumulator {
	now := time.Now()
	return &slotAccumulator{
		slot:         slot,
		dataShreds:   make(map[uint32]*parsedShred),
		createdAt:    now,
		lastUpdateAt: now,
	}
}

func (a *slotAccumulator) push(shred *parsedShred) ([]batchPayload, error) {
	if _, exists := a.dataShreds[shred.Index]; exists {
		return nil, nil
	}

	a.dataShreds[shred.Index] = shred
	a.lastUpdateAt = time.Now()
	if shred.LastInSlot {
		a.slotComplete = true
	}

	return a.collectReadyBatches()
}

func (a *slotAccumulator) collectReadyBatches() ([]batchPayload, error) {
	start := uint32(0)
	if a.lastProcessedBatchIdx != nil {
		start = *a.lastProcessedBatchIdx + 1
	}

	var out []batchPayload
	for {
		end, ok := a.findNextReadyBatchEnd(start)
		if !ok {
			return out, nil
		}

		batchData, err := a.combineBatchData(start, end)
		if err != nil {
			return out, err
		}
		out = append(out, batchPayload{
			slot: a.slot,
			data: batchData,
		})

		processedEnd := end
		a.lastProcessedBatchIdx = &processedEnd
		start = end + 1
	}
}

func (a *slotAccumulator) findNextReadyBatchEnd(start uint32) (uint32, bool) {
	if len(a.dataShreds) == 0 {
		return 0, false
	}

	for idx := start; ; idx++ {
		shred, ok := a.dataShreds[idx]
		if !ok {
			return 0, false
		}
		if shred.BatchComplete {
			return idx, true
		}
	}
}

func (a *slotAccumulator) hasContiguousRange(start, end uint32) bool {
	for idx := start; idx <= end; idx++ {
		if _, ok := a.dataShreds[idx]; !ok {
			return false
		}
	}
	return true
}

func (a *slotAccumulator) combineBatchData(start, end uint32) ([]byte, error) {
	if !a.hasContiguousRange(start, end) {
		return nil, fmt.Errorf("missing shreds in range %d-%d", start, end)
	}

	totalSize := 0
	for idx := start; idx <= end; idx++ {
		totalSize += len(a.dataShreds[idx].Data)
	}

	data := make([]byte, 0, totalSize)
	for idx := start; idx <= end; idx++ {
		shred, ok := a.dataShreds[idx]
		if !ok {
			return nil, fmt.Errorf("missing shred %d", idx)
		}
		data = append(data, shred.Data...)
	}
	return data, nil
}

func (a *slotAccumulator) expired(ttl time.Duration, now time.Time) bool {
	return now.Sub(a.lastUpdateAt) > ttl
}
