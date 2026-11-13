package storage

import (
	"bytes"
	"encoding/binary"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

// diskEntries lists every key of the database with its value, a bucket as a
// key that ends with "/".
func diskEntries(tb testing.TB, s *Store) map[string][]byte {
	tb.Helper()
	out := map[string][]byte{}
	var walk func(path string, b *bolt.Bucket) error
	walk = func(path string, b *bolt.Bucket) error {
		return b.ForEach(func(k, v []byte) error {
			if v == nil {
				out[path+string(k)+"/"] = nil
				return walk(path+string(k)+"/", b.Bucket(k))
			}
			out[path+string(k)] = bytes.Clone(v)
			return nil
		})
	}
	err := s.db.View(func(tx *bolt.Tx) error {
		return tx.ForEach(func(name []byte, b *bolt.Bucket) error { return walk(string(name)+"/", b) })
	})
	if err != nil {
		tb.Fatal(err)
	}
	return out
}

// BenchmarkInsertCost reports what one insert leaves on disk next to its
// time: values put, buckets created, bytes of keys and values, and how many
// of those bytes are the record itself. One insert per transaction, no fsync.
func BenchmarkInsertCost(b *testing.B) {
	for _, diffuse := range []bool{false, true} {
		name := "same-zone"
		if diffuse {
			name = "distinct-zones"
		}
		b.Run(name, func(b *testing.B) {
			store, err := OpenWithOptions(filepath.Join(b.TempDir(), "insert.db"), "D", "test", 1<<30, Options{NoSync: true})
			if err != nil {
				b.Fatal(err)
			}
			defer store.Close()
			holder, err := store.CausalHolder("D")
			if err != nil {
				b.Fatal(err)
			}
			if err := store.InitCausal(protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, causal.Genesis{Cluster: "test", Holder: holder}); err != nil {
				b.Fatal(err)
			}
			insert := func(i uint64) {
				id := strconv.FormatUint(i, 10)
				location := "W000000000000000"
				if diffuse {
					var key protocol.ID
					binary.BigEndian.PutUint64(key[4:], i)
					location = protocol.EncodeName(key)
				}
				record := Record{Collection: "0AABCDEFGH123456", Location: location, ID: id, Metrics: []float64{1, 2, 3, 4, 5}}
				if _, _, err := store.Apply("request-"+id, record); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			for i := range b.N {
				insert(uint64(i) + 1)
			}
			b.StopTimer()

			before := diskEntries(b, store)
			insert(uint64(b.N) + 1)
			var puts, buckets, size, record int
			for key, value := range diskEntries(b, store) {
				old, known := before[key]
				if known && bytes.Equal(old, value) {
					continue
				}
				if value == nil {
					buckets++
					continue
				}
				puts++
				size += len(key) + len(value)
				if strings.HasPrefix(key, "live/") && strings.Contains(key, "/\x01") {
					record = len(value)
				}
			}
			b.ReportMetric(float64(puts), "puts/insert")
			b.ReportMetric(float64(buckets), "buckets/insert")
			b.ReportMetric(float64(size), "disk-B/insert")
			b.ReportMetric(float64(record), "record-B/insert")
		})
	}
}
