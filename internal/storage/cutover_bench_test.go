package storage

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// BenchmarkZoneCutover measures the storage part of the no-writer window:
// freeze, stage, emit and install, with real fsyncs on both disks. Setup and
// warm copy are excluded. There is no transport, activation or competing load;
// these figures are a local lower bound, not a cluster latency percentile.
func BenchmarkZoneCutover(b *testing.B) { benchmarkZoneCutover(b, false) }

// New collections must persist their local IDs before their first live rows.
// Keep this case separate: its manifest fsyncs can dominate the cutover.
func BenchmarkNewCollectionZoneCutover(b *testing.B) { benchmarkZoneCutover(b, true) }

func benchmarkZoneCutover(b *testing.B, newCollections bool) {
	for _, count := range []int{1, 16, 64, 512} {
		b.Run(fmt.Sprintf("zones=%d", count), func(b *testing.B) {
			var slowest time.Duration
			for range b.N {
				b.StopTimer()
				dir := b.TempDir()
				source, err := OpenWithOptions(filepath.Join(dir, "source"), "D", "test", 1<<28, Options{})
				if err != nil {
					b.Fatal(err)
				}
				target, err := OpenWithOptions(filepath.Join(dir, "target"), "J", "test", 1<<28, Options{})
				if err != nil {
					source.Close()
					b.Fatal(err)
				}
				sh, _ := source.CausalHolder("d")
				th, _ := target.CausalHolder("j")
				genesis := causal.Genesis{Cluster: "test", Holder: sh}
				root := protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}
				for _, store := range []*Store{source, target} {
					if err := store.InitCausal(root, genesis); err != nil {
						b.Fatal(err)
					}
				}
				zones := make([]protocol.ZoneKey, count)
				// Seed in one durable transaction outside the measured window.
				err = source.update(func(tx *Tx) error {
					for i := range count {
						r := Record{Collection: "Demo000000000000", Location: fmt.Sprintf("%04x", i), ID: "row", Metrics: []float64{1}}
						if newCollections {
							r.Collection, r.Location = fmt.Sprintf("collection-%05d", i), "aa"
						}
						w, err := newWriteRequest(fmt.Sprintf("seed-%d", i), r)
						if err != nil {
							return err
						}
						var out writeOutcome
						if err := source.applyWrite(tx, w, &out); err != nil {
							return err
						}
						if out.refuse != nil {
							return out.refuse
						}
						zones[i] = w.zone
					}
					return nil
				})
				if err != nil {
					b.Fatal(err)
				}
				offer, err := source.CaptureCausal("op", genesis.Token(), th, causal.Region{})
				if err != nil {
					b.Fatal(err)
				}
				if _, err := target.PreloadCausal(offer); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				started := time.Now()
				snaps, err := source.FreezeZones("op", zones)
				if err != nil {
					b.Fatal(err)
				}
				if err := target.StageZones("op", sh.VNode, snaps); err != nil {
					b.Fatal(err)
				}
				zts, err := source.EmitZoneTransfers("op", zones)
				if err != nil {
					b.Fatal(err)
				}
				if err := target.InstallZones("op", zts); err != nil {
					b.Fatal(err)
				}
				slowest = max(slowest, time.Since(started))
				b.StopTimer()
				if err := source.Close(); err != nil {
					b.Fatal(err)
				}
				if err := target.Close(); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(slowest.Microseconds())/1000, "max-ms")
		})
	}
}
