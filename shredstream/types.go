package shredstream

type Transaction struct {
	Signatures [][]byte
	Raw        []byte
}

type parsedShred struct {
	Slot          uint64
	Index         uint32
	FECSetIndex   uint32
	Data          []byte
	BatchComplete bool
	LastInSlot    bool
}

type txEvent struct {
	slot uint64
	txs  []Transaction
}

type batchPayload struct {
	slot uint64
	data []byte
}
