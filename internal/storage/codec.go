package storage

import (
	"encoding/binary"
	"encoding/json"
	"fmt"

	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

func zoneBytes(z protocol.ZoneKey) []byte { return []byte(sealKey(z)) }

func number(n uint64) []byte {
	var out [8]byte
	binary.BigEndian.PutUint64(out[:], n)
	return out[:]
}

// counter reads a number written by number. A missing bucket, key or
// malformed value counts as zero.
func counter(b *bolt.Bucket, key []byte) uint64 {
	if b == nil {
		return 0
	}
	v := b.Get(key)
	if len(v) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(v)
}

func sequence(b *bolt.Bucket) uint64 {
	return counter(b, sequenceKey)
}
func putJSON(b interface{ Put([]byte, []byte) error }, key []byte, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return b.Put(key, raw)
}
func readJSON(b interface{ Get([]byte) []byte }, key []byte, v any) error {
	raw := b.Get(key)
	if raw == nil {
		return fmt.Errorf("missing durable field %s", key)
	}
	return json.Unmarshal(raw, v)
}
func zoneBucket(parent *bolt.Bucket, z protocol.ZoneKey) (*bolt.Bucket, error) {
	return parent.CreateBucketIfNotExists(zoneBytes(z))
}
func recordZone(r Record) (protocol.ZoneKey, error) {
	if r.ID == "" {
		return protocol.ZoneKey{}, fmt.Errorf("record identity required")
	}
	return protocol.NewZoneKey(r.Collection, r.Location)
}
