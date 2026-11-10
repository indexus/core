package storage

import (
	"bytes"
	"fmt"
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

// The only storage layout: namespaced values in one bucket per zone.
var storageFormatKey = []byte("storage-format")
var storageFormat = []byte("indexus-flat-1")

const (
	recordPrefix  byte = 1
	receiptPrefix byte = 2
)

type zoneTable struct {
	bucket *bolt.Bucket
	prefix byte
}

func zoneRecords(z *bolt.Bucket) *zoneTable {
	if z == nil {
		return nil
	}
	return &zoneTable{z, recordPrefix}
}
func zoneOperations(z *bolt.Bucket) *zoneTable {
	if z == nil {
		return nil
	}
	return &zoneTable{z, receiptPrefix}
}
func (t *zoneTable) key(k []byte) []byte {
	out := make([]byte, len(k)+1)
	out[0] = t.prefix
	copy(out[1:], k)
	return out
}
func (t *zoneTable) Get(k []byte) []byte   { return t.bucket.Get(t.key(k)) }
func (t *zoneTable) Put(k, v []byte) error { return t.bucket.Put(t.key(k), v) }

// Writes resolve their key and previous value once for planning, capacity
// accounting and Put, all inside the same transaction.
type zoneEntry struct {
	bucket     *bolt.Bucket
	key, value []byte
}

func (t *zoneTable) entry(key []byte) zoneEntry {
	physical := t.key(key)
	return zoneEntry{t.bucket, physical, t.bucket.Get(physical)}
}
func (e zoneEntry) delta(value []byte) int64 {
	if e.value == nil {
		return int64(len(e.key) + len(value))
	}
	return int64(len(value) - len(e.value))
}
func (e zoneEntry) put(value []byte) error { return e.bucket.Put(e.key, value) }
func (t *zoneTable) Cursor() *zoneCursor   { return &zoneCursor{t.bucket.Cursor(), t.prefix} }
func (t *zoneTable) ForEach(fn func([]byte, []byte) error) error {
	c := t.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		if err := fn(k, v); err != nil {
			return err
		}
	}
	return nil
}

type zoneCursor struct {
	cursor *bolt.Cursor
	prefix byte
}

func (c *zoneCursor) decode(k, v []byte) ([]byte, []byte) {
	if len(k) == 0 || k[0] != c.prefix {
		return nil, nil
	}
	return k[1:], v
}
func (c *zoneCursor) First() ([]byte, []byte) {
	return c.decode(c.cursor.Seek([]byte{c.prefix}))
}
func (c *zoneCursor) Seek(k []byte) ([]byte, []byte) {
	key := make([]byte, len(k)+1)
	key[0] = c.prefix
	copy(key[1:], k)
	return c.decode(c.cursor.Seek(key))
}
func (c *zoneCursor) Next() ([]byte, []byte) { return c.decode(c.cursor.Next()) }
func clearZoneRecords(z *bolt.Bucket) error {
	c := z.Cursor()
	prefix := []byte{recordPrefix}
	// Deletion changes cursor indexes. Seek again so adjacent records cannot
	// be skipped; this only touches the replaced zone, never the collection.
	for k, _ := c.Seek(prefix); len(k) > 0 && k[0] == recordPrefix; k, _ = c.Seek(prefix) {
		if err := c.Delete(); err != nil {
			return err
		}
	}
	return nil
}

// Stored keys use collection NUL location. Decode in one place, without the
// temporary slice-of-slices produced by SplitN for every inventory zone.
func decodeZoneKey(raw []byte) (protocol.ZoneKey, error) {
	collection, location, ok := bytes.Cut(raw, []byte{0})
	if !ok {
		return protocol.ZoneKey{}, fmt.Errorf("invalid zone key")
	}
	return protocol.NewZoneKey(string(collection), string(location))
}
