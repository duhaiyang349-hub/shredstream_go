package shredstream

import (
	"encoding/binary"
	"fmt"
	"math/big"
)

const (
	maxTxPerEntry      = 10_000
	maxSignaturesPerTx = 64
)

const base58Alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"

func encodeBase58(b []byte) string {
	x := new(big.Int).SetBytes(b)
	mod := new(big.Int)
	zero := big.NewInt(0)
	base := big.NewInt(58)

	var result []byte
	for x.Cmp(zero) > 0 {
		x.DivMod(x, base, mod)
		result = append(result, base58Alphabet[mod.Int64()])
	}

	for _, v := range b {
		if v != 0 {
			break
		}
		result = append(result, '1')
	}

	for i, j := 0, len(result)-1; i < j; i, j = i+1, j-1 {
		result[i], result[j] = result[j], result[i]
	}

	return string(result)
}

func (tx *Transaction) Signature() string {
	if len(tx.Signatures) == 0 {
		return ""
	}
	return encodeBase58(tx.Signatures[0])
}

func decodeBatchTransactions(data []byte) ([]Transaction, error) {
	if len(data) < 8 {
		return nil, nil
	}

	entryCount := binary.LittleEndian.Uint64(data[:8])
	if entryCount > 100_000 {
		return nil, fmt.Errorf("corrupt entry_count: %d exceeds limit", entryCount)
	}

	pos := 8
	txs := make([]Transaction, 0, 32)

	for entryIdx := uint64(0); entryIdx < entryCount; entryIdx++ {
		if pos+48 > len(data) {
			return nil, fmt.Errorf("entry %d truncated", entryIdx)
		}

		pos += 8 + 32
		txCount := binary.LittleEndian.Uint64(data[pos : pos+8])
		if txCount > maxTxPerEntry {
			return nil, fmt.Errorf("corrupt tx_count: %d exceeds limit", txCount)
		}
		pos += 8

		for i := uint64(0); i < txCount; i++ {
			txStart := pos
			txLen, sigs, err := parseTransaction(data, pos)
			if err != nil {
				return nil, fmt.Errorf("parse entry %d tx %d: %w", entryIdx, i, err)
			}
			if txLen < 0 {
				return nil, fmt.Errorf("entry %d tx %d truncated", entryIdx, i)
			}

			txEnd := pos + txLen
			txRaw := make([]byte, txLen)
			copy(txRaw, data[txStart:txEnd])

			txs = append(txs, Transaction{
				Signatures: sigs,
				Raw:        txRaw,
			})
			pos = txEnd
		}
	}

	if pos > len(data) {
		return nil, fmt.Errorf("decoded past batch length")
	}

	return txs, nil
}

func parseTransaction(buf []byte, pos int) (int, [][]byte, error) {
	start := pos

	if pos >= len(buf) {
		return -1, nil, nil
	}
	sigCount, n := decodeCompactU16(buf, pos)
	if n < 0 {
		return -1, nil, nil
	}
	if sigCount > maxSignaturesPerTx {
		return -1, nil, fmt.Errorf("corrupt sig_count: %d exceeds limit", sigCount)
	}
	pos += n

	sigsEnd := pos + sigCount*64
	if sigsEnd > len(buf) {
		return -1, nil, nil
	}

	sigs := make([][]byte, sigCount)
	for i := 0; i < sigCount; i++ {
		sig := make([]byte, 64)
		copy(sig, buf[pos:pos+64])
		sigs[i] = sig
		pos += 64
	}

	if pos >= len(buf) {
		return -1, nil, nil
	}
	msgFirst := buf[pos]
	isVersioned := msgFirst >= 0x80
	if isVersioned {
		pos++
	}

	pos += 3
	if pos > len(buf) {
		return -1, nil, nil
	}

	acctCount, n := decodeCompactU16(buf, pos)
	if n < 0 {
		return -1, nil, nil
	}
	pos += n
	pos += acctCount * 32
	if pos > len(buf) {
		return -1, nil, nil
	}

	pos += 32
	if pos > len(buf) {
		return -1, nil, nil
	}

	ixCount, n := decodeCompactU16(buf, pos)
	if n < 0 {
		return -1, nil, nil
	}
	pos += n

	for ix := 0; ix < ixCount; ix++ {
		pos++
		if pos > len(buf) {
			return -1, nil, nil
		}

		acctLen, n := decodeCompactU16(buf, pos)
		if n < 0 {
			return -1, nil, nil
		}
		pos += n
		pos += acctLen
		if pos > len(buf) {
			return -1, nil, nil
		}

		dataLen, n := decodeCompactU16(buf, pos)
		if n < 0 {
			return -1, nil, nil
		}
		pos += n
		pos += dataLen
		if pos > len(buf) {
			return -1, nil, nil
		}
	}

	if isVersioned {
		atlCount, n := decodeCompactU16(buf, pos)
		if n < 0 {
			return -1, nil, nil
		}
		pos += n

		for atl := 0; atl < atlCount; atl++ {
			pos += 32
			if pos > len(buf) {
				return -1, nil, nil
			}

			wLen, n := decodeCompactU16(buf, pos)
			if n < 0 {
				return -1, nil, nil
			}
			pos += n
			pos += wLen
			if pos > len(buf) {
				return -1, nil, nil
			}

			rLen, n := decodeCompactU16(buf, pos)
			if n < 0 {
				return -1, nil, nil
			}
			pos += n
			pos += rLen
			if pos > len(buf) {
				return -1, nil, nil
			}
		}
	}

	return pos - start, sigs, nil
}

func decodeCompactU16(buf []byte, pos int) (int, int) {
	if pos >= len(buf) {
		return 0, -1
	}

	b0 := buf[pos]
	if b0 < 0x80 {
		return int(b0), 1
	}

	if pos+1 >= len(buf) {
		return 0, -1
	}
	b1 := buf[pos+1]
	if b1 < 0x80 {
		return int(b0&0x7F) | (int(b1) << 7), 2
	}

	if pos+2 >= len(buf) {
		return 0, -1
	}
	b2 := buf[pos+2]
	return int(b0&0x7F) | (int(b1&0x7F) << 7) | (int(b2) << 14), 3
}
