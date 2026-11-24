package storage

import (
	"errors"
	"github.com/indexus/go-indexus-core/internal/tree"
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
)

// Counterexamples to authorizing writes from the XOR address alone. No global
// membership change is needed for a local disk to lose permission to ACK.
func TestSameXORAddressDoesNotBypassFreezeOrDiskIdentity(t *testing.T) {
	source, g := routingStore(t)
	row := Record{Collection: "0000000000000001", Location: "00", ID: "one"}
	zone, _ := recordZone(row)
	before, err := source.CausalRouting()
	if err != nil {
		t.Fatal(err)
	}
	address, err := before.Route(zone.ID)
	if err != nil || address != g.Holder {
		t.Fatal("bad initial route")
	}
	if _, err := source.PrepareCausal("moving", g.Token(), causal.Holder{VNode: "J", Host: "J", Storage: "disk-j"}, tree.Region{}); err != nil {
		t.Fatal(err)
	}
	after, err := source.CausalRouting()
	if err != nil {
		t.Fatal(err)
	}
	unchanged, _ := after.Route(zone.ID)
	if unchanged != address || after.Digest() != before.Digest() {
		t.Fatal("freeze changed the address; counterexample is invalid")
	}
	if before.snapshot.causalKnowledge != after.snapshot.causalKnowledge {
		t.Fatal("local freeze duplicated unchanged proof graph")
	}
	if _, _, _, err := source.ApplyRecord("after-freeze", row); !errors.Is(err, ErrFrozen) {
		t.Fatalf("address bypassed disk fence: %v", err)
	}
	path := source.path
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenWithOptions(path, "D", "test", 1<<26, Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if _, _, _, err := reopened.ApplyRecord("after-restart", row); !errors.Is(err, ErrFrozen) {
		t.Fatalf("restart erased fence at same address: %v", err)
	}
	// A new empty disk with the same vnode name and same routing knowledge also
	// cannot acknowledge writes. Placement binds a durable disk incarnation.
	empty, err := OpenWithOptions(filepath.Join(t.TempDir(), "empty.db"), "D", "test", 1<<26, Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer empty.Close()
	root, _ := before.Identity()
	if err := empty.InitCausalReceiver(root, g); err != nil {
		t.Fatal(err)
	}
	route, err := empty.CausalRouting()
	if err != nil {
		t.Fatal(err)
	}
	same, _ := route.Route(zone.ID)
	if same != address {
		t.Fatal("empty disk has different routing knowledge")
	}
	if _, _, _, err := empty.ApplyRecord("wrong-disk", row); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("name/address installed an empty disk: %v", err)
	}
}
