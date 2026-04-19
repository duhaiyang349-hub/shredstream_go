package shredstream

import (
	"encoding/binary"
	"fmt"
)

const (
	offsetShredVariant = 64
	offsetShredSlot    = 65
	offsetShredIndex   = 73
	offsetFECSetIndex  = 79
	offsetFlags        = 85
	offsetSize         = 86
	offsetDataPayload  = 88

	flagDataComplete = 0x40
	flagLastInSlot   = 0xC0
)

func parseShred(raw []byte) (*parsedShred, error) {
	if len(raw) < offsetDataPayload {
		return nil, fmt.Errorf("shred too short: %d", len(raw))
	}

	if !isDataShredVariant(raw[offsetShredVariant]) {
		return nil, nil
	}

	size := int(binary.LittleEndian.Uint16(raw[offsetSize : offsetSize+2]))
	if size < offsetDataPayload {
		return nil, fmt.Errorf("invalid data shred size: %d", size)
	}
	if size > len(raw) {
		return nil, fmt.Errorf("declared shred size %d exceeds packet size %d", size, len(raw))
	}

	flags := raw[offsetFlags]
	data := make([]byte, size-offsetDataPayload)
	copy(data, raw[offsetDataPayload:size])

	return &parsedShred{
		Slot:          binary.LittleEndian.Uint64(raw[offsetShredSlot : offsetShredSlot+8]),
		Index:         binary.LittleEndian.Uint32(raw[offsetShredIndex : offsetShredIndex+4]),
		FECSetIndex:   binary.LittleEndian.Uint32(raw[offsetFECSetIndex : offsetFECSetIndex+4]),
		Data:          data,
		BatchComplete: flags&flagDataComplete == flagDataComplete || flags&flagLastInSlot == flagLastInSlot,
		LastInSlot:    flags&flagLastInSlot == flagLastInSlot,
	}, nil
}

func isDataShredVariant(variant byte) bool {
	return variant&0x80 == 0x80
}
