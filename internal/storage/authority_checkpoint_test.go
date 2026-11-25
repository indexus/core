package storage

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
)

func TestAuthorityCheckpointDiskRoundTripsKeepACKsAndIgnoreObsoleteInstalls(t *testing.T) {
	paths := []string{filepath.Join(t.TempDir(), "A"), filepath.Join(t.TempDir(), "B")}
	names := []string{"A", "B"}
	stores := make([]*Store, 2)
	open := func(i int) *Store {
		s, e := OpenWithOptions(paths[i], names[i], "test", 1<<26, Options{})
		if e != nil {
			t.Fatal(e)
		}
		return s
	}
	for i := range stores {
		stores[i] = open(i)
	}
	defer func() {
		for _, s := range stores {
			_ = s.Close()
		}
	}()
	holders := make([]causal.Holder, 2)
	for i, s := range stores {
		holders[i], _ = s.CausalHolder(names[i])
	}
	root := tree.VNodeDescriptor{Name: "A", ID: tree.ID{1}}
	g := causal.Genesis{Cluster: "test", Holder: holders[0]}
	for _, s := range stores {
		if e := s.InitCausal(root, g); e != nil {
			t.Fatal(e)
		}
	}
	token := g.Token()
	owner := 0
	var old CausalTransfer
	var oldFlips []causal.ZoneTransfer
	row := Record{Collection: "Demo000000000000", Location: "aa", ID: "record", Metrics: []float64{0}}
	if _, e := stores[0].Write("initial", row); e != nil {
		t.Fatal(e)
	}
	for turn := 0; turn < 30; turn++ {
		target := 1 - owner
		src, dst := stores[owner], stores[target]
		op := fmt.Sprintf("round-%d", turn)
		offer, e := src.PrepareCausal(op, token, holders[target], tree.Region{})
		if e != nil {
			t.Fatalf("%d prepare: %v", turn, e)
		}
		if turn == 0 {
			old = offer
		}
		if e := src.CompactAuthority(context.Background()); !errors.Is(e, ErrNotReady) {
			t.Fatalf("compacted a frozen transfer: %v", e)
		}
		if e := dst.StageCausal(offer); e != nil {
			t.Fatalf("%d stage: %v", turn, e)
		}
		if e := emitAllZoneTransfers(src, op); e != nil {
			t.Fatal(e)
		}
		if turn == 0 {
			zone, _ := tree.NewZoneKey(row.Collection, row.Location)
			oldFlips, e = src.ZoneTransfers(zone)
			if e != nil || len(oldFlips) == 0 {
				t.Fatalf("missing original point flip: %v", e)
			}
		}
		c, e := src.EmitCausal(op)
		if e != nil {
			t.Fatal(e)
		}
		if e := dst.InstallCausal(c); e != nil {
			t.Fatalf("%d install: %v", turn, e)
		}
		if turn == 0 {
			activation := causal.ActivationRecord{VNode: tree.VNodeDescriptor{Name: "B", ID: tree.ID{128}}, Holder: holders[1], Op: causal.Dot{Actor: holders[1].Storage, Sequence: 1}, Proof: []causal.Token{{Certificate: c.Digest(), Index: 0}}}
			if e := dst.MergeCausal(causal.TopologyDelta{Activations: []causal.ActivationRecord{activation}}); e != nil {
				t.Fatal(e)
			}
		}
		if e := src.CompleteCausal(op); e != nil {
			t.Fatal(e)
		}
		for _, s := range stores {
			if e := s.CollectTransferred(op); e != nil {
				t.Fatal(e)
			}
		}
		// Propagate the validated membership/current authority before checkpointing.
		ds, e := dst.CausalState()
		if e != nil {
			t.Fatal(e)
		}
		if e := src.MergeCausal(ds.Delta); e != nil {
			t.Fatal(e)
		}
		for i, s := range stores {
			if e := s.CompactAuthority(context.Background()); e != nil {
				t.Fatalf("%d compact disk %d: %v", turn, i, e)
			}
		}
		state, e := dst.CausalState()
		if e != nil {
			t.Fatal(e)
		}
		if state.Delta.Checkpoint == nil || len(state.Delta.Certificates) != 0 || len(state.Delta.Checkpoint.Authority.Grants) != 1 || len(state.Transfers) != 0 || len(state.Installed) != 1 {
			t.Fatalf("history retained at %d: certs=%d ops=%d installed=%d", turn, len(state.Delta.Certificates), len(state.Transfers), len(state.Installed))
		}
		token = state.Installed[0]
		owner = target
		row.Metrics[0] = float64(turn + 1)
		if _, e := dst.Write(fmt.Sprintf("ack-%d", turn), row); e != nil {
			t.Fatal(e)
		}
		// Reopening cannot erase the fence or the installed current right.
		if turn%5 == 0 {
			if e := dst.Close(); e != nil {
				t.Fatal(e)
			}
			stores[target] = open(target)
			dst = stores[target]
		}
		if turn > 0 {
			if e := stores[1].StageZones(old.Certificate.Operation, old.Certificate.From.VNode, old.Snapshots); e == nil {
				t.Fatal("old lot recreated staging after its admission was compacted")
			}
			// Obsolete commands are idempotent ACKs, never a remount or a grant.
			// The data and write-permission checks below must remain unchanged.
			if e := stores[1].StageCausal(old); e != nil {
				t.Fatal(e)
			}
			if e := stores[1].InstallCausal(old.Certificate); e != nil {
				t.Fatal(e)
			}
		}
		if turn == 29 {
			// Even an old certified staging image left on disk cannot bypass
			// the current parent check and overwrite a later acknowledged value.
			if e := stores[1].update(func(tx *Tx) error {
				for _, snap := range old.Snapshots {
					if e := restageSnapshot(tx, old.Certificate.Operation, old.Certificate.From.VNode, snap); e != nil {
						return e
					}
					if e := certifySnapshot(tx, old.Certificate.Operation, old.Certificate.From.VNode, snap); e != nil {
						return e
					}
				}
				return nil
			}); e != nil {
				t.Fatal(e)
			}
			if e := stores[1].InstallZones(old.Certificate.Operation, oldFlips); e == nil {
				t.Fatal("old certified lot overwrote current authority after compaction")
			}
		}
		zone, _ := tree.NewZoneKey(row.Collection, row.Location)
		snap, e := dst.Snapshot(zone)
		if e != nil || len(snap.Records) != 1 || snap.Records[0].Metrics[0] != float64(turn+1) {
			t.Fatalf("old replay lost current ACK at %d: %v", turn, e)
		}
		if _, e := stores[1-owner].Write(fmt.Sprintf("old-writer-%d", turn), row); e == nil {
			t.Fatal("two writable disks")
		}
		for disk, store := range stores {
			if e := store.view(func(tx *Tx) error {
				delegations, err := readDelegations(tx)
				if err != nil {
					return err
				}
				if disk == owner && len(delegations) != 0 || disk != owner && (len(delegations) != 1 || delegations[0].Region != (tree.Region{}) || delegations[0].Holder != holders[owner]) {
					t.Fatalf("turn=%d disk=%d: current successor grew with history or changed on replay: %+v", turn, disk, delegations)
				}
				return nil
			}); e != nil {
				t.Fatal(e)
			}
		}
	}
}

func TestAuthorityCheckpointDefersWhileColdProofsArePinned(t *testing.T) {
	for _, key := range [][]byte{coldDrainKey, coldPinKey} {
		t.Run(string(key), func(t *testing.T) {
			s := openTestData(t, filepath.Join(t.TempDir(), "store"), "D")
			defer s.Close()
			initTestCausal(t, s)
			before, _ := s.CausalState()
			if err := s.update(func(tx *Tx) error { return tx.put(meta(key), []byte(`{}`)) }); err != nil {
				t.Fatal(err)
			}
			if err := s.CompactAuthority(context.Background()); !errors.Is(err, ErrNotReady) {
				t.Fatalf("compacted pinned cold proofs: %v", err)
			}
			after, _ := s.CausalState()
			if causal.Hash(before.Delta) != causal.Hash(after.Delta) {
				t.Fatal("deferred checkpoint mutated authority")
			}
		})
	}
}

func TestWarmAdmissionSurvivesReopenWithoutAuthorizingRegionalInstall(t *testing.T) {
	source := openTestData(t, filepath.Join(t.TempDir(), "source"), "A")
	defer source.Close()
	path := filepath.Join(t.TempDir(), "target")
	target := openTestData(t, path, "B")
	defer func() { target.Close() }()
	from, _ := source.CausalHolder("a")
	to, _ := target.CausalHolder("b")
	root := tree.VNodeDescriptor{Name: "A", ID: tree.ID{1}}
	genesis := causal.Genesis{Cluster: "test", Holder: from}
	for _, s := range []*Store{source, target} {
		if err := s.InitCausal(root, genesis); err != nil {
			t.Fatal(err)
		}
		if err := s.CompactAuthority(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	offer, err := source.BeginCausal(context.Background(), "empty", genesis.Token(), to, tree.Region{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := target.PreloadCausal(offer); err != nil {
		t.Fatal(err)
	}
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	target = openTestData(t, path, "B")
	state, err := target.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	admitted := state.Transfers["empty"]
	if !sameReservation(admitted.Certificate, offer.Certificate) || admitted.Frozen || admitted.Installed {
		t.Fatal("warm admission was lost or became installed")
	}
	if err := target.InstallCausal(offer.Certificate); !errors.Is(err, ErrNotReady) {
		t.Fatalf("warm admission authorized install: %v", err)
	}
	if err := target.CompactAuthority(context.Background()); !errors.Is(err, ErrNotReady) {
		t.Fatalf("compacted an admitted pending operation: %v", err)
	}
	// A replay cannot silently change the chosen authority output.
	altered := offer
	altered.Certificate.Outputs = append([]causal.Grant(nil), offer.Certificate.Outputs...)
	altered.Certificate.Outputs[0].Holder.Host = "other-endpoint"
	if _, err := target.PreloadCausal(altered); !errors.Is(err, ErrConflict) {
		t.Fatalf("replaced durable admission: %v", err)
	}
}
