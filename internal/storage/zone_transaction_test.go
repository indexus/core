package storage

import (
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

func frozenZoneTransaction(t *testing.T) (*Store, []Snapshot, []causal.ZoneTransfer) {
	t.Helper()
	source := openTestData(t, filepath.Join(t.TempDir(), "source.db"), "D")
	target := openTestData(t, filepath.Join(t.TempDir(), "target.db"), "J")
	t.Cleanup(func() { source.Close(); target.Close() })
	sh, _ := source.CausalHolder("source")
	th, _ := target.CausalHolder("target")
	root := protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{255}}
	genesis := causal.Genesis{Cluster: "test", Holder: sh}
	for _, store := range []*Store{source, target} {
		if err := store.InitCausal(root, genesis); err != nil {
			t.Fatal(err)
		}
	}
	for _, location := range []string{"aa", "ab"} {
		if _, err := source.Write("seed:"+location, Record{Collection: "Demo000000000000", Location: location, ID: "row", Metrics: []float64{1}}); err != nil {
			t.Fatal(err)
		}
	}
	offer, err := source.PrepareCausal("op", genesis.Token(), th, causal.Region{})
	if err != nil {
		t.Fatal(err)
	}
	keys := make([]protocol.ZoneKey, len(offer.Snapshots))
	for i, snap := range offer.Snapshots {
		keys[i] = snap.Zone
	}
	transfers, err := source.EmitZoneTransfers("op", keys)
	if err != nil {
		t.Fatal(err)
	}
	return target, offer.Snapshots, transfers
}

func TestZoneTransactionsEnforceOneAdmissionContract(t *testing.T) {
	t.Run("stage-capacity", func(t *testing.T) {
		target, snaps, _ := frozenZoneTransaction(t)
		target.capacity = 1
		if err := target.StageZones("op", "D", snaps); !errors.Is(err, ErrDataCapacity) {
			t.Fatalf("stage escaped capacity: %v", err)
		}
		if _, err := stagedProgress(target, "op", snaps[0].Zone); !errors.Is(err, ErrNotReady) {
			t.Fatalf("partial stage persisted: %v", err)
		}
	})
	t.Run("install-capacity", func(t *testing.T) {
		target, snaps, proofs := frozenZoneTransaction(t)
		if err := target.StageZones("op", "D", snaps); err != nil {
			t.Fatal(err)
		}
		target.capacity = 1
		if err := target.InstallZones("op", proofs); !errors.Is(err, ErrDataCapacity) {
			t.Fatalf("installation escaped capacity: %v", err)
		}
		state, err := target.CausalState()
		if err != nil {
			t.Fatal(err)
		}
		if len(state.Delta.ZoneTransfers) != 0 {
			t.Fatal("failed install published proof knowledge")
		}
		for _, st := range zoneStates(t, target, "op") {
			if st.Installed {
				t.Fatal("failed install mounted a partial zone")
			}
		}
	})
	t.Run("operation-binding", func(t *testing.T) {
		target, snaps, proofs := frozenZoneTransaction(t)
		if err := target.StageZones("different-op", "D", snaps); err != nil {
			t.Fatal(err)
		}
		if err := target.InstallZone("different-op", proofs[0]); !errors.Is(err, ErrConflict) {
			t.Fatalf("foreign operation installed: %v", err)
		}
	})
	t.Run("frozen-sequence-binding", func(t *testing.T) {
		target, snaps, proofs := frozenZoneTransaction(t)
		if err := target.StageZones("op", "D", snaps); err != nil {
			t.Fatal(err)
		}
		wrong := proofs[0]
		wrong.Seq++
		if err := target.InstallZone("op", wrong); !errors.Is(err, ErrSequence) {
			t.Fatalf("proof sequence did not match certified bytes: %v", err)
		}
	})
	t.Run("replacement-rolls-back-whole-batch", func(t *testing.T) {
		target, snaps, _ := frozenZoneTransaction(t)
		if err := target.StageZones("op", "D", snaps); err != nil {
			t.Fatal(err)
		}
		changed := append([]Snapshot(nil), snaps...)
		changed[0].Records = append([]Record(nil), snaps[0].Records...)
		changed[0].Records[0].Metrics = []float64{9}
		changed[1].Zone.Collection = "other"
		if err := target.StageZones("op", "D", changed); err == nil {
			t.Fatal("invalid replacement accepted")
		}
		old, err := snaps[0].Seal()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := target.Certify("op", "D", old); err != nil {
			t.Fatalf("rollback lost the old certified staging: %v", err)
		}
	})
}

func TestEmptyZoneBatchesDoNotCreateControlState(t *testing.T) {
	target, _, _ := frozenZoneTransaction(t)
	before, err := target.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := target.FreezeZones("", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := target.EmitZoneTransfers("", nil); err != nil {
		t.Fatal(err)
	}
	if err := target.StageZones("", "", nil); err != nil {
		t.Fatal(err)
	}
	if err := target.InstallZones("", nil); err != nil {
		t.Fatal(err)
	}
	after, err := target.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatal("empty batch changed durable protocol control")
	}
}

func TestInstalledZoneCannotBeRestagedByALateSnapshot(t *testing.T) {
	target, snaps, proofs := frozenZoneTransaction(t)
	if err := target.StageZones("op", "D", snaps); err != nil {
		t.Fatal(err)
	}
	if err := target.InstallZone("op", proofs[0]); err != nil {
		t.Fatal(err)
	}
	late := snaps[0]
	late.Records = append([]Record(nil), late.Records...)
	late.Records[0].Metrics = []float64{99}
	if err := target.StageZone("op", "D", late); err != nil {
		t.Fatal(err)
	}
	original, err := snaps[0].Seal()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := target.Certify("op", "D", original); err != nil {
		t.Fatalf("late snapshot replaced an already installed certified base: %v", err)
	}
}

func TestSealOnlyCertificationBindsDurableCopyWithoutGrantingAuthority(t *testing.T) {
	for _, altered := range []bool{false, true} {
		t.Run(map[bool]string{false: "correct", true: "wrong-digest"}[altered], func(t *testing.T) {
			target, snaps, proofs := frozenZoneTransaction(t)
			if _, err := target.Prepare("op", "D", snaps); err != nil {
				t.Fatal(err)
			}
			seals := make([]ZoneSeal, len(snaps))
			for i, snap := range snaps {
				var err error
				if seals[i], err = snap.Seal(); err != nil {
					t.Fatal(err)
				}
			}
			if altered {
				seals[len(seals)-1].Digest[0] ^= 1
			}
			err := target.CertifyZones("op", "D", seals)
			if altered {
				if !errors.Is(err, ErrSequence) {
					t.Fatalf("wrong copy certified: %v", err)
				}
				for _, st := range zoneStates(t, target, "op") {
					if st.Sealed {
						t.Fatal("failed certification retained a sealed sibling")
					}
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := target.Apply("too-early", snaps[0].Records[0]); err == nil {
				t.Fatal("certified bytes alone authorized a write")
			}
			if err := target.InstallZones("op", proofs); err != nil {
				t.Fatal(err)
			}
			for i, snap := range snaps {
				got, err := target.Snapshot(snap.Zone)
				if err != nil {
					t.Fatal(err)
				}
				seal, err := got.Seal()
				if err != nil || seal != seals[i] {
					t.Fatal("installed bytes differ from the certified copy")
				}
			}
		})
	}
}
