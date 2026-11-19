package storage

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/protocol"
)

// W2 and W4 of docs/design/convergent-replication-wiring.md at the store: a
// replica's shadow copy of an owner's zone follows the owner's history, is
// invisible to reads, inventory and fold admission, and resumes after a
// restart without a gap.
func TestSHADOW_CopyIsInvisibleFollowsHistoryAndResumes(t *testing.T) {
	owner := openTestData(t, filepath.Join(t.TempDir(), "owner.db"), "O")
	defer owner.Close()
	initTestCausal(t, owner)
	path := filepath.Join(t.TempDir(), "replica.db")
	replica := openTestData(t, path, "R")
	initTestCausal(t, replica)

	zone, _ := protocol.NewZoneKey("Demo000000000000", "ab")
	write := func(i int) {
		if _, err := owner.Write(fmt.Sprint("w", i), Record{Collection: zone.Collection, Location: zone.Location, ID: fmt.Sprint("row-", i), Metrics: []float64{1}}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 3 {
		write(i)
	}
	inventory, err := owner.CausalInventory()
	if err != nil || len(inventory) != 1 {
		t.Fatalf("owner inventory: %v %d", err, len(inventory))
	}
	ownerHolder, _ := owner.CausalHolder("O")
	progress, err := replica.PreloadShadow(ownerHolder, inventory)
	if err != nil {
		t.Fatal(err)
	}
	seq := progress[sealKey(zone)]
	for i := 3; i < 6; i++ {
		write(i)
	}
	mirror := func(after uint64) error {
		now, err := owner.CausalInventory()
		if err != nil {
			t.Fatal(err)
		}
		batch, err := owner.MutationsBatch([]MutationRange{{Zone: zone, After: after, Through: now[0].Seq}})
		if err != nil {
			t.Fatal(err)
		}
		return replica.MirrorShadow(ownerHolder, batch)
	}
	if err := mirror(seq); err != nil {
		t.Fatal(err)
	}
	current := inventory[0].Seq + 3
	if got, ok, err := replica.ShadowSeq(ownerHolder, zone); err != nil || !ok || got != current {
		t.Fatalf("shadow seq %d %t %v, want %d", got, ok, err, current)
	}

	// SHADOW-1: nothing of the copy is live on the replica.
	if live, err := replica.CausalInventory(); err != nil || len(live) != 0 {
		t.Fatalf("replica inventory shows %d zones (%v)", len(live), err)
	}
	if err := replica.view(func(tx *Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		if pendingCausal(state, tx) {
			t.Error("a shadow copy counts as a pending transfer: folds would never start")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// W4: after a restart the copy resumes from its sequence; a gap is refused.
	if err := replica.Close(); err != nil {
		t.Fatal(err)
	}
	replica = openTestData(t, path, "R")
	defer replica.Close()
	if got, ok, _ := replica.ShadowSeq(ownerHolder, zone); !ok || got != current {
		t.Fatalf("after restart: seq %d %t, want %d", got, ok, current)
	}
	write(6)
	write(7)
	if err := mirror(current + 1); !errors.Is(err, ErrSequence) {
		t.Fatalf("a gap was accepted: %v", err)
	}
	if err := mirror(current); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := replica.ShadowSeq(ownerHolder, zone); got != current+2 {
		t.Fatalf("seq %d after catching up, want %d", got, current+2)
	}
}
