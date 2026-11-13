package storage

// RequestReceipt retains replay identity, not a second copy of the old value.
// A matching retry supplies the value and reconstructs its original Mutation.
// These receipts are retained indefinitely; no session expiry is implied.
type RequestReceipt struct {
	Digest     [32]byte
	RequestID  string
	Seq        uint64
	Collection string
	Location   string
}

func requestReceipt(m Mutation, recordDigest [32]byte) RequestReceipt {
	return RequestReceipt{Digest: recordDigest, RequestID: m.RequestID, Seq: m.Seq, Collection: m.Record.Collection, Location: m.Record.Location}
}
