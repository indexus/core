package cluster

import (
	"encoding/binary"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

// Compare the same authority, receipts and history with and without fsync,
// and individual versus grouped commits. NoSync is a measurement control only.
func BenchmarkCausalInsert(b *testing.B) {
	for _, diffuse := range []bool{false, true} {
		zones := "same-zone"
		if diffuse {
			zones = "distinct-zones"
		}
		for _, mode := range []struct {
			name    string
			options DataOptions
		}{
			{"durable-update", DataOptions{}},
			{"durable-batch", DataOptions{BatchWrites: true, BatchSize: 256, BatchDelay: 2 * time.Millisecond}},
			{"logical-update", DataOptions{NoSync: true}},
			{"logical-batch", DataOptions{NoSync: true, BatchWrites: true, BatchSize: 256, BatchDelay: 2 * time.Millisecond}},
		} {
			b.Run(zones+"/"+mode.name, func(b *testing.B) {
				store, err := OpenDataWithOptions(filepath.Join(b.TempDir(), "insert.db"), "D", "test", 1<<30, mode.options)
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
				var next atomic.Uint64
				before := store.db.Stats()
				var firstTx, lastTx int
				if err := store.db.View(func(tx *bolt.Tx) error { firstTx = tx.ID(); return nil }); err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				b.SetParallelism(4)
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						i := next.Add(1)
						id := strconv.FormatUint(i, 10)
						location := "W000000000000000"
						if diffuse {
							var key protocol.ID
							binary.BigEndian.PutUint64(key[4:], i)
							location = protocol.EncodeName(key)
						}
						_, _, err := store.Apply(0, id, Record{Collection: "0AABCDEFGH123456", Location: location, ID: id, Metrics: []float64{1, 2}})
						if err != nil {
							b.Error(err)
							return
						}
					}
				})
				b.StopTimer()
				after := store.db.Stats()
				if err := store.db.View(func(tx *bolt.Tx) error { lastTx = tx.ID(); return nil }); err != nil {
					b.Fatal(err)
				}
				b.ReportMetric(float64(b.N)/float64(lastTx-firstTx), "inserts/commit")
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "inserts/s")
				b.ReportMetric(float64(after.TxStats.GetWriteTime()-before.TxStats.GetWriteTime())/float64(time.Microsecond)/float64(b.N), "bolt-write-us/op")
			})
		}
	}
}
