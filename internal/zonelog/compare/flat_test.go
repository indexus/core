package compare

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	bolt "go.etcd.io/bbolt"
)

// flatEngine mocks "bbolt with IXR1 and flat keys" (docs/protocol/ixr1.md):
// four buckets, binary values, no bucket per zone, no history. It has no
// authority check, no usage accounting and no summary: it is the floor of
// what that layout costs, not a store.
//
//	records   collection \0 location \0 id          → IXR1 record
//	receipts  collection \0 location \0 request id  → day, seq, digest (48 B)
//	zones     collection \0 location                → seq, planning counters (56 B)
//	requests  request id                            → collection \0 location
type flatEngine struct {
	db   *bolt.DB
	path string
}

var flatBuckets = [][]byte{[]byte("records"), []byte("receipts"), []byte("zones"), []byte("requests")}

func openFlat(dir string) (*flatEngine, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "flat.db")
	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: time.Second, InitialMmapSize: 16 << 30})
	if err != nil {
		return nil, err
	}
	db.MaxBatchSize, db.MaxBatchDelay = 256, 2*time.Millisecond
	err = db.Update(func(tx *bolt.Tx) error {
		for _, name := range flatBuckets {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return err
			}
		}
		return nil
	})
	return &flatEngine{db, path}, err
}

func (e *flatEngine) apply(request string, r record) error {
	zone := []byte(r.collection + "\x00" + r.location)
	value := make([]byte, 16, 16+8*len(r.metrics)+len(r.payload))
	value[0], value[2] = 1, byte(len(r.metrics))
	binary.LittleEndian.PutUint32(value[4:], uint32(len(r.payload)))
	binary.LittleEndian.PutUint64(value[8:], math.Float64bits(1))
	for _, v := range r.metrics {
		value = binary.LittleEndian.AppendUint64(value, math.Float64bits(v))
	}
	value = append(value, r.payload...)
	digest := sha256.Sum256(value)
	return e.db.Batch(func(tx *bolt.Tx) error {
		receipts, zones := tx.Bucket(flatBuckets[1]), tx.Bucket(flatBuckets[2])
		receiptKey := append(append(bytes.Clone(zone), 0), request...)
		if receipts.Get(receiptKey) != nil {
			return nil // a retry
		}
		state := make([]byte, 56)
		copy(state, zones.Get(zone))
		seq := binary.LittleEndian.Uint64(state) + 1
		binary.LittleEndian.PutUint64(state, seq)
		receipt := make([]byte, 48)
		binary.LittleEndian.PutUint64(receipt[8:], seq)
		copy(receipt[16:], digest[:])
		recordKey := append(append(bytes.Clone(zone), 0), r.id...)
		tx.Bucket(flatBuckets[0]).Get(recordKey) // the record this write replaces
		for _, put := range []struct {
			bucket     *bolt.Bucket
			key, value []byte
		}{
			{tx.Bucket(flatBuckets[0]), recordKey, value},
			{receipts, receiptKey, receipt},
			{zones, zone, state},
			{tx.Bucket(flatBuckets[3]), []byte(request), zone},
		} {
			if err := put.bucket.Put(put.key, put.value); err != nil {
				return err
			}
		}
		return nil
	})
}

func (e *flatEngine) applyBatch([]string, []record) error { return nil }

// scan visits the records at or below a zone: one range of the records
// bucket, because a location is a prefix of the locations below it.
func (e *flatEngine) scan(collection, zone string, visit func(location, value []byte) bool) error {
	prefix := []byte(collection + "\x00" + strings.TrimPrefix(zone, "@"))
	return e.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(flatBuckets[0]).Cursor()
		for k, v := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, v = c.Next() {
			location := k[len(collection)+1:]
			if !visit(location[:bytes.IndexByte(location, 0)], v) {
				return nil
			}
		}
		return nil
	})
}

func (e *flatEngine) children(collection, zone string) (count int64, err error) {
	var sums [65][]float64
	depth := len(strings.TrimPrefix(zone, "@"))
	err = e.scan(collection, zone, func(location, value []byte) bool {
		i := 0
		if len(location) > depth {
			i = 1 + strings.IndexByte(alphabet, location[depth])
		}
		for len(sums[i]) < int(value[2]) {
			sums[i] = append(sums[i], 0)
		}
		for j := range sums[i][:value[2]] {
			sums[i][j] += math.Float64frombits(binary.LittleEndian.Uint64(value[16+8*j:]))
		}
		count++
		return true
	})
	return count, err
}

func (e *flatEngine) zone(collection, zone string, limit int) (n int, err error) {
	err = e.scan(collection, zone, func(_, value []byte) bool {
		_ = bytes.Clone(value)
		n++
		return n < limit
	})
	return n, err
}

func (e *flatEngine) settle() error { return nil }

func (e *flatEngine) diskBytes() (int64, int64) {
	info, _ := os.Stat(e.path)
	return info.Size(), info.Size()
}
