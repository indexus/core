package storage

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// Explore every durable cut in the source/receiver protocol using reopened
// databases, duplicate controls and writes in the frozen interval.
func TestCausalCrashCutsPreserveSingleWriterAndAcknowledgedRows(t *testing.T) {
	for cut := 0; cut <= 5; cut++ {
		t.Run(fmt.Sprint(cut), func(t *testing.T) {
			sp, tp := filepath.Join(t.TempDir(), "source.db"), filepath.Join(t.TempDir(), "target.db")
			source, target := openTestData(t, sp, "D"), openTestData(t, tp, "J")
			defer func() { source.Close(); target.Close() }()
			sh, _ := source.CausalHolder("source")
			th, _ := target.CausalHolder("target")
			record := Record{Collection: "Demo000000000000", Location: "aa", ID: "acknowledged", Metrics: []float64{5}}
			zone, err := recordZone(record)
			if err != nil {
				t.Fatal(err)
			}
			root := protocol.VNodeDescriptor{Name: "D", ID: zone.ID}
			root.ID[0] ^= 128
			added := protocol.VNodeDescriptor{Name: "J", ID: zone.ID}
			genesis := causal.Genesis{Cluster: "test", Holder: sh}
			for _, store := range []*Store{source, target} {
				if err := store.InitCausal(root, genesis); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := source.Write("ack", record); err != nil {
				t.Fatal(err)
			}
			view := protocol.NewView(0)
			_ = view.Add(root.Name, root.ID)
			_ = view.Add(added.Name, added.ID)
			region, _ := causal.Cell(view, "J")
			var offer CausalTransfer
			var certificate causal.Certificate
			steps := []func() error{
				func() error {
					var e error
					offer, e = source.PrepareCausal("op", genesis.Token(), th, region)
					return e
				},
				func() error {
					if offer.Installed {
						return nil
					}
					return target.StageCausal(offer)
				},
				func() error {
					if e := emitAllZoneTransfers(source, "op"); e != nil {
						return e
					}
					var e error
					certificate, e = source.EmitCausal("op")
					return e
				},
				func() error { return target.InstallCausal(certificate) },
				func() error { return source.CompleteCausal("op") },
			}
			for _, step := range steps[:cut] {
				if err := step(); err != nil {
					t.Fatal(err)
				}
			}
			source.Close()
			target.Close()
			source = openTestData(t, sp, "D")
			target = openTestData(t, tp, "J")
			if cut > 0 {
				if _, err := source.Write("during-fence", record); !errors.Is(err, ErrFrozen) && !errors.Is(err, ErrNotOwner) {
					t.Fatalf("reopened donor ACK: %v", err)
				}
			}
			// Repeating the entire operation must preserve the same successor and bytes.
			for _, step := range steps {
				if err := step(); err != nil {
					t.Fatal(err)
				}
			}
			activation := causal.ActivationRecord{VNode: added, Holder: th, Op: causal.Dot{Actor: th.Storage, Sequence: 1}, Proof: []causal.Token{{Certificate: certificate.Digest(), Index: 0}}}
			if err := target.MergeCausal(causal.TopologyDelta{Activations: []causal.ActivationRecord{activation}}); err != nil {
				t.Fatal(err)
			}
			snap, err := target.Snapshot(zone)
			if err != nil || len(snap.Records) != 1 {
				t.Fatalf("ACK lost: %+v %v", snap, err)
			}
			if _, _, err := target.Apply("ack", record); err != nil {
				t.Fatal(err)
			}
			future := record
			future.Collection = "Future0000000000"
			future.ID = "new-zone"
			// Same location prefix means this previously absent zone is in the same half.
			futureZone, err := recordZone(future)
			if err != nil {
				t.Fatal(err)
			}
			if !region.Contains(futureZone.ID) {
				t.Fatal("fixture outside transfer")
			}
			writers := 0
			for _, store := range []*Store{source, target} {
				if _, err := store.Write("future", future); err == nil {
					writers++
				} else if !errors.Is(err, ErrNotOwner) {
					t.Fatal(err)
				}
			}
			if writers != 1 {
				t.Fatalf("empty zone has %d writers", writers)
			}
		})
	}
}
