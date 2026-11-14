package storage

import (
	"encoding/binary"
	"encoding/json"
	"fmt"

	"github.com/indexus/go-indexus-core/internal/protocol"
)

func zoneBytes(z protocol.ZoneKey) []byte { return []byte(sealKey(z)) }

func number(n uint64) []byte {
	var out [8]byte
	binary.BigEndian.PutUint64(out[:], n)
	return out[:]
}

// counter reads a number written by number. A missing bucket, key or
// malformed value counts as zero.
func counter(b *Bucket, key []byte) uint64 {
	if b == nil {
		return 0
	}
	v := b.Get(key)
	if len(v) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(v)
}

// meta is the path of a row of the meta bucket.
func meta(name []byte) string { return key(metaBucket, name) }

// number8 reads a number written by number at path; anything else is zero.
func (tx *Tx) number8(path string) uint64 {
	if v := tx.value(path); len(v) == 8 {
		return binary.BigEndian.Uint64(v)
	}
	return 0
}

func (tx *Tx) putJSON(path string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return tx.put(path, raw)
}

func (tx *Tx) readJSON(path string, v any) error {
	raw := tx.value(path)
	if raw == nil {
		return fmt.Errorf("missing durable field %s", split(path)[len(split(path))-1])
	}
	return json.Unmarshal(raw, v)
}

func sequence(b *Bucket) uint64 {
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
func zoneBucket(parent *Bucket, z protocol.ZoneKey) (*Bucket, error) {
	return parent.CreateBucketIfNotExists(zoneBytes(z))
}
func recordZone(r Record) (protocol.ZoneKey, error) {
	if r.ID == "" {
		return protocol.ZoneKey{}, fmt.Errorf("record identity required")
	}
	return protocol.NewZoneKey(r.Collection, r.Location)
}
