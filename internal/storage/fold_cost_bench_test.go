package storage

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/tree"
)

// What moving one-record zones costs each side today, lot by lot, next to
// the work no protocol can avoid: read and seal at the source, write the
// records once at the receiver. The floor leaves out the receipts and what a
// unit costs once (its right, its capacity check, its commits). Measured on
// 2026-11-29: 161 and 206 µs per zone today, 23 and 13 µs for the floor
// (docs/design/cold-fold-by-unit.md).
//
//	go test ./internal/storage -run '^$' -bench FoldCost -benchtime 1x
func BenchmarkFoldCost(b *testing.B) {
	const zones, lotZones = 8192, 128
	defer func(was bool) { verifyUsage = was }(verifyUsage)
	verifyUsage = false // the tests' differential scan of usage is not a cost of the node
	records := make([]Record, zones)
	for i := range records {
		records[i] = Record{Collection: "Demo000000000000", Location: fmt.Sprintf("a%05d", i), ID: "item", Metrics: []float64{1}, Payload: []byte(`{"v":"0123456789012345678901234567890123456789"}`)}
	}
	seed := func(b *testing.B) (source, target *Store, op CausalTransfer, keys []tree.ZoneKey) {
		source, target, genesis := ticketStores(b)
		for i, r := range records {
			if _, err := source.Write(fmt.Sprintf("w%d", i), r); err != nil {
				b.Fatal(err)
			}
			z, _ := recordZone(r)
			keys = append(keys, z)
		}
		return source, target, ticketAdmission(b, source, target, genesis.Right().ID, tree.Region{}), keys
	}
	perZone := func(b *testing.B, name string, d time.Duration) {
		b.ReportMetric(float64(d.Microseconds())/zones, name+"-µs/zone")
	}
	b.Run("today", func(b *testing.B) {
		source, target, op, keys := seed(b)
		var read, fence, stage, mount, ack time.Duration
		b.ResetTimer()
		for start := 0; start < zones; start += lotZones {
			lot := keys[start : start+lotZones]
			mark := time.Now()
			snaps, err := source.Snapshots(context.Background(), lot, 1<<30)
			if err != nil {
				b.Fatal(err)
			}
			read += time.Since(mark)
			offer := op
			offer.Snapshots = snaps
			mark = time.Now()
			if _, err = target.PreloadCausal(offer); err != nil {
				b.Fatal(err)
			}
			stage += time.Since(mark)
			mark = time.Now()
			commit, err := source.PrepareColdFence(op.Cession.ID, lot)
			if err != nil {
				b.Fatal(err)
			}
			_, seals, proofs, err := commit()
			if err != nil {
				b.Fatal(err)
			}
			fence += time.Since(mark)
			mark = time.Now()
			if err = target.MountZones(op.Cession.ID, source.node, nil, seals, nil, proofs); err != nil {
				b.Fatal(err)
			}
			mount += time.Since(mark)
			mark = time.Now()
			if err = source.AckZoneInstalls(op.Cession.ID, lot); err != nil {
				b.Fatal(err)
			}
			ack += time.Since(mark)
		}
		b.StopTimer()
		perZone(b, "source-read", read)
		perZone(b, "source-fence", fence)
		perZone(b, "source-ack", ack)
		perZone(b, "target-stage", stage)
		perZone(b, "target-mount", mount)
		perZone(b, "source", read+fence+ack)
		perZone(b, "target", stage+mount)
	})
	for _, unit := range []int{128, 2048, 8192} {
		b.Run(fmt.Sprintf("floor/unit=%d", unit), func(b *testing.B) {
			source, target, _, keys := seed(b)
			var read, write time.Duration
			b.ResetTimer()
			for start := 0; start < zones; start += unit {
				lot := keys[start : start+unit]
				mark := time.Now()
				snaps, err := source.Snapshots(context.Background(), lot, 1<<30)
				if err != nil {
					b.Fatal(err)
				}
				for _, snap := range snaps {
					if _, err = snap.Seal(); err != nil {
						b.Fatal(err)
					}
				}
				read += time.Since(mark)
				mark = time.Now()
				err = target.updateCausal(func(tx *Tx, _ CausalState) error {
					for _, snap := range snaps {
						for _, r := range snap.Records {
							if err := tx.putCleared(snap.Zone, r); err != nil {
								return err
							}
						}
						if err := tx.put(liveZone(snap.Zone).row(sequenceKey), number(snap.Seq)); err != nil {
							return err
						}
					}
					return nil
				})
				if err != nil {
					b.Fatal(err)
				}
				write += time.Since(mark)
			}
			b.StopTimer()
			perZone(b, "source", read)
			perZone(b, "target", write)
		})
	}
}
