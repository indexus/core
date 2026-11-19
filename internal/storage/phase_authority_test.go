package storage

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// Every durable cut is probed concurrently on both disks, before and after
// reopening them. Equal-address ancestors are separate authority identities.
func TestAuthorityAndCompleteReadsAtEveryDurableHandoffCut(t *testing.T) {
	for _, collection := range []string{"0000000000000001", "0000000000000000"} {
		t.Run(collection, func(t *testing.T) {
			paths := [2]string{filepath.Join(t.TempDir(), "source.db"), filepath.Join(t.TempDir(), "target.db")}
			names := [2]string{"D", "J"}
			stores := [2]*Store{openTestData(t, paths[0], names[0]), openTestData(t, paths[1], names[1])}
			defer func() {
				for _, store := range stores {
					store.Close()
				}
			}()
			sh, _ := stores[0].CausalHolder("source")
			th, _ := stores[1].CausalHolder("target")
			root := protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{255}}
			genesis := causal.Genesis{Cluster: "test", Holder: sh}
			for _, store := range stores {
				if err := store.InitCausal(root, genesis); err != nil {
					t.Fatal(err)
				}
			}
			rows := []Record{{Collection: collection, Location: "0", ID: "same-row", Metrics: []float64{1}}, {Collection: collection, Location: "00", ID: "same-row", Metrics: []float64{2}}}
			zones := make([]protocol.ZoneKey, len(rows))
			for i, row := range rows {
				zones[i], _ = recordZone(row)
				if _, err := stores[0].Write("seed:"+row.Location, row); err != nil {
					t.Fatal(err)
				}
			}
			targetVNode := protocol.VNodeDescriptor{Name: "J", ID: zones[0].ID}
			if targetVNode.ID.IsZero() {
				targetVNode.ID[11] = 1
			}
			checks, unavailable := 0, 0
			check := func(phase string, want [2]int) {
				t.Helper()
				for _, restart := range []bool{false, true} {
					if restart {
						for i, store := range stores {
							if err := store.Close(); err != nil {
								t.Fatal(err)
							}
							stores[i] = openTestData(t, paths[i], names[i])
						}
					}
					type result struct {
						zone, node int
						applied    bool
						err        error
					}
					results := make(chan result, 4)
					start := make(chan struct{})
					var wait sync.WaitGroup
					for zone, row := range rows {
						for node, store := range stores {
							wait.Add(1)
							go func(zone, node int, store *Store, row Record) {
								defer wait.Done()
								<-start
								_, applied, err := store.Apply(fmt.Sprintf("probe:%s:%t:%d:%d", phase, restart, zone, node), row)
								results <- result{zone, node, applied, err}
							}(zone, node, store, row)
						}
					}
					close(start)
					wait.Wait()
					close(results)
					writers := [2]int{}
					for r := range results {
						if r.err == nil && r.applied {
							writers[r.zone]++
							if want[r.zone] != r.node {
								t.Fatalf("%s restart=%t: unexpected writer %d for %s", phase, restart, r.node, zones[r.zone].Location)
							}
						} else if !errors.Is(r.err, ErrFrozen) && !errors.Is(r.err, ErrNotOwner) && !errors.Is(r.err, ErrNotReady) {
							t.Fatalf("%s: invalid probe result: %+v", phase, r)
						}
					}
					for i, n := range writers {
						expected := 1
						if want[i] < 0 {
							expected = 0
						}
						if n != expected {
							t.Fatalf("%s restart=%t: %d writers for %s, want %d", phase, restart, n, zones[i].Location, expected)
						}
					}
					// During a transfer both disks may serve a zone (readableIn);
					// readers keep one copy, so rows are counted once.
					complete, count, seen := true, 0, map[string]bool{}
					for _, store := range stores {
						inventory, err := store.CausalInventory()
						if err != nil {
							if !errors.Is(err, ErrFrozen) && !errors.Is(err, ErrNotReady) {
								t.Fatal(err)
							}
							complete = false
							continue
						}
						for _, zone := range inventory {
							for _, r := range zone.Records {
								if k := zone.Zone.Location + "/" + r.ID; !seen[k] {
									seen[k] = true
									count++
								}
							}
						}
					}
					if complete && count != len(rows) {
						t.Fatalf("%s: falsely complete inventory: %d records", phase, count)
					}
					if !complete {
						unavailable++
					}
					checks++
				}
			}
			check("initial", [2]int{0, 0})
			offer, err := stores[0].CaptureCausal("move", genesis.Token(), th, causal.Region{})
			if err != nil {
				t.Fatal(err)
			}
			check("captured", [2]int{0, 0})
			offer, err = stores[0].CaptureCausal("move", genesis.Token(), th, causal.Region{})
			if err != nil {
				t.Fatal(err)
			}
			progress, err := stores[1].PreloadCausal(offer)
			if err != nil {
				t.Fatal(err)
			}
			check("preloaded", [2]int{0, 0})
			for _, zoneIndex := range []int{1, 0} {
				z := zones[zoneIndex]
				frozen, err := stores[0].FreezeZone("move", z)
				if err != nil {
					t.Fatal(err)
				}
				want := [2]int{0, 1}
				want[zoneIndex] = -1
				check("frozen:"+z.Location, want)
				mutations, err := stores[0].Mutations(z, progress[sealKey(z)], frozen.Seq)
				if err != nil {
					t.Fatal(err)
				}
				if err := stores[1].Mirror("move", z, mutations); err != nil {
					t.Fatal(err)
				}
				if err := stores[1].StageZone("move", "D", frozen); err != nil {
					t.Fatal(err)
				}
				check("certified:"+z.Location, want)
				proof, err := stores[0].EmitZoneTransfer("move", z)
				if err != nil {
					t.Fatal(err)
				}
				check("emitted:"+z.Location, want)
				if err := stores[1].InstallZone("move", proof); err != nil {
					t.Fatal(err)
				}
				if zoneIndex == 1 {
					check("installed-inactive", [2]int{0, -1})
					activation := causal.ActivationRecord{VNode: targetVNode, Holder: th, Op: causal.Dot{Actor: th.Storage, Sequence: 1}, ZoneProof: []causal.ZoneRef{z}}
					if err := stores[1].MergeCausal(causal.TopologyDelta{Activations: []causal.ActivationRecord{activation}}); err != nil {
						t.Fatal(err)
					}
				}
				want[zoneIndex] = 1
				check("installed-active:"+z.Location, want)
			}
			final, err := stores[0].FreezeRegion("move")
			if err != nil {
				t.Fatal(err)
			}
			check("region-frozen", [2]int{1, 1})
			if err := stores[1].StageCausal(final); err != nil {
				t.Fatal(err)
			}
			certificate, err := stores[0].EmitCausal("move")
			if err != nil {
				t.Fatal(err)
			}
			check("region-emitted-before-delivery", [2]int{1, 1})
			if err := stores[1].MergeCausal(causal.TopologyDelta{Certificates: []causal.Certificate{certificate}}); err != nil {
				t.Fatal(err)
			}
			check("region-known-not-mounted", [2]int{-1, -1})
			if err := stores[1].InstallCausal(certificate); err != nil {
				t.Fatal(err)
			}
			check("region-installed-unconfirmed", [2]int{1, 1})
			if err := stores[0].CompleteCausal("move"); err != nil {
				t.Fatal(err)
			}
			check("confirmed-collected", [2]int{1, 1})
			t.Logf("cuts=%d, explicit unavailable inventories=%d; no double writer and no false complete inventory", checks, unavailable)
		})
	}
}

func TestRetiredHolderWithStaleTopologyNeverRegainsWriterAfterTwoHandoffs(t *testing.T) {
	names := []string{"D", "J", "K"}
	var stores []*Store
	for _, name := range names {
		stores = append(stores, openTestData(t, filepath.Join(t.TempDir(), name+".db"), name))
	}
	defer func() {
		for _, store := range stores {
			store.Close()
		}
	}()
	var holders []causal.Holder
	for i, store := range stores {
		holder, _ := store.CausalHolder(names[i])
		holders = append(holders, holder)
	}
	root := protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{255}}
	genesis := causal.Genesis{Cluster: "test", Holder: holders[0]}
	for _, store := range stores {
		if err := store.InitCausal(root, genesis); err != nil {
			t.Fatal(err)
		}
	}
	row := Record{Collection: "0000000000000001", Location: "00", ID: "row", Metrics: []float64{1}}
	if _, err := stores[0].Write("seed", row); err != nil {
		t.Fatal(err)
	}
	cuts := 0
	probe := func(label string, want int) {
		t.Helper()
		cuts++
		writers := 0
		for i, store := range stores {
			_, applied, err := store.Apply(fmt.Sprintf("stale:%d:%d", cuts, i), row)
			if err == nil && applied {
				writers++
				if i != want {
					t.Fatalf("%s: retired/uninstalled writer %s", label, names[i])
				}
			} else if !errors.Is(err, ErrFrozen) && !errors.Is(err, ErrNotOwner) && !errors.Is(err, ErrNotReady) {
				t.Fatalf("%s: %v", label, err)
			}
		}
		expected := 1
		if want < 0 {
			expected = 0
		}
		if writers != expected {
			t.Fatalf("%s: writers=%d want=%d", label, writers, expected)
		}
	}
	probe("initial", 0)
	token := genesis.Token()
	var ancient causal.TopologyDelta
	for hop := 0; hop < 2; hop++ {
		source, target := stores[hop], stores[hop+1]
		if hop == 1 {
			state, err := source.CausalState()
			if err != nil {
				t.Fatal(err)
			}
			if err := target.MergeCausal(state.Delta); err != nil {
				t.Fatal(err)
			}
		}
		offer, err := source.PrepareCausal(fmt.Sprintf("hop-%d", hop), token, holders[hop+1], causal.Region{})
		if err != nil {
			t.Fatal(err)
		}
		probe("frozen", -1)
		if err := target.StageCausal(offer); err != nil {
			t.Fatal(err)
		}
		if err := emitAllZoneTransfers(source, offer.Certificate.Operation); err != nil {
			t.Fatal(err)
		}
		certificate, err := source.EmitCausal(offer.Certificate.Operation)
		if err != nil {
			t.Fatal(err)
		}
		probe("emitted", -1)
		if err := target.InstallCausal(certificate); err != nil {
			t.Fatal(err)
		}
		probe("installed-inactive", -1)
		descriptor := protocol.VNodeDescriptor{Name: names[hop+1], ID: protocol.ID{byte(128 >> hop)}}
		token = causal.Token{Certificate: certificate.Digest(), Index: 0}
		activation := causal.ActivationRecord{VNode: descriptor, Holder: holders[hop+1], Op: causal.Dot{Actor: holders[hop+1].Storage, Sequence: 1}, Proof: []causal.Token{token}}
		if err := target.MergeCausal(causal.TopologyDelta{Activations: []causal.ActivationRecord{activation}}); err != nil {
			t.Fatal(err)
		}
		if err := source.CompleteCausal(offer.Certificate.Operation); err != nil {
			t.Fatal(err)
		}
		probe("active-confirmed", hop+1)
		if hop == 0 {
			state, _ := source.CausalState()
			ancient = state.Delta
		}
	}
	// D has never learned the second handoff or either activation. Its pure
	// XOR view still contains only D; durable consumption must win over it.
	snapshot, err := stores[0].CausalRouting()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Current().Len() != 1 {
		t.Fatal("fixture unexpectedly refreshed retired membership")
	}
	for _, store := range stores {
		if err := store.MergeCausal(ancient); err != nil {
			t.Fatal(err)
		}
	}
	probe("ancient-gossip-replayed", 2)
	t.Logf("%d cuts across 3 holders; retired root retained a one-member stale view", cuts)
}
