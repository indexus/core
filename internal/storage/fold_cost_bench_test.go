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
// records once at the receiver. "today" is the lots of a hot handoff, which
// a cold fold used until UNIT-1; "units" is the unit path of unit.go, whose
// source also drops the rows it ceded (source-collect, outside the cutover,
// not in "source"); "floor" leaves out the receipts and what a unit costs
// once (its right, its capacity check, its commits).
// docs/design/cold-fold-by-unit.md has the measures.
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
			_, seals, proofs, err := source.FenceZones(op.Cession.ID, lot)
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
	b.Run("units", func(b *testing.B) {
		source, target, genesis := ticketStores(b)
		for i, r := range records {
			if _, err := source.Write(fmt.Sprintf("w%d", i), r); err != nil {
				b.Fatal(err)
			}
		}
		ctx := context.Background()
		var read, seal, install, collect time.Duration
		units := 0
		b.ResetTimer()
		for ; ; units++ {
			right, found, err := source.DeepestRight(genesis.Right().Region)
			if err != nil {
				b.Fatal(err)
			}
			if !found {
				break
			}
			region, _, err := source.HandoffGrainBytes(ctx, right.Region, 1<<30, 256<<10)
			if err != nil {
				b.Fatal(err)
			}
			unit := admitUnit(b, source, target, right.ID, region)
			mark := time.Now()
			unit.copyAll()
			read += time.Since(mark)
			mark = time.Now()
			unit.freeze()
			c := unit.seal()
			seal += time.Since(mark)
			mark = time.Now()
			if err = target.InstallUnit(c, unit.spooled()); err != nil {
				b.Fatal(err)
			}
			install += time.Since(mark)
			mark = time.Now()
			if err = source.CompleteCausal(unit.id); err != nil {
				b.Fatal(err)
			}
			if err = source.CollectTransferred(unit.id); err != nil {
				b.Fatal(err)
			}
			collect += time.Since(mark)
		}
		b.StopTimer()
		b.ReportMetric(float64(units), "units")
		perZone(b, "source-read", read)
		perZone(b, "source-seal", seal)
		perZone(b, "source-collect", collect)
		perZone(b, "source", read+seal)
		perZone(b, "target", install)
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
