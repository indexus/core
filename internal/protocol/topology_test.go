package protocol

import (
	"errors"
	"testing"

	"github.com/indexus/go-indexus-core/internal/testoracle"
)

func TestViewOwnerIgnoresCapacity(t *testing.T) {
	v := NewView(1)
	d, err := DecodeName("0123456789ABCDEF")
	if err != nil {
		t.Fatal(err)
	}
	j, err := DecodeName("FEDCBA9876543210")
	if err != nil {
		t.Fatal(err)
	}
	if err := v.Add("D", d); err != nil {
		t.Fatal(err)
	}
	if err := v.Add("J", j); err != nil {
		t.Fatal(err)
	}
	z, err := ZoneID("colAAAAAAAAAAA", "ab")
	if err != nil {
		t.Fatal(err)
	}
	a := v.Owner(z)
	b := v.Owner(z)
	if a != b {
		t.Fatal("Owner is not deterministic")
	}
	if a != testoracle.OwnerSlow(z, []ID{d, j}) {
		t.Fatal("View.Owner diverged from the slow oracle")
	}
}

func TestViewRejectsDuplicateID(t *testing.T) {
	v := NewView(0)
	id, err := DecodeName("0123456789ABCDEF")
	if err != nil {
		t.Fatal(err)
	}
	if err := v.Add("A", id); err != nil {
		t.Fatal(err)
	}
	if err := v.Add("B", id); err == nil {
		t.Fatal("expected duplicate id")
	}
}

func TestDeltaApplyThenCAS(t *testing.T) {
	v := NewView(3)
	d, _ := DecodeName("0123456789ABCDEF")
	j, _ := DecodeName("FEDCBA9876543210")
	if err := v.Add("D", d); err != nil {
		t.Fatal(err)
	}
	store := NewTopologyStore(v)
	next, err := store.CAS(v.Digest, Delta{Add: []VNodeDescriptor{{ID: j, Name: "J"}}})
	if err != nil {
		t.Fatal(err)
	}
	if next.Len() != 2 || next.Generation != 4 {
		t.Fatalf("gen=%d len=%d", next.Generation, next.Len())
	}
	if _, err := store.CAS(v.Digest, Delta{Add: []VNodeDescriptor{{ID: j, Name: "J"}}}); err == nil {
		t.Fatal("stale digest must fail")
	}
}

func TestTOPO2_StaleDigestRejected(t *testing.T) {
	v := NewView(3)
	d, _ := DecodeName("0123456789ABCDEF")
	j, _ := DecodeName("FEDCBA9876543210")
	if err := v.Add("D", d); err != nil {
		t.Fatal(err)
	}
	store := NewTopologyStore(v)
	stale := v.Digest
	stale[0] ^= 0xff
	_, err := store.CAS(stale, Delta{Add: []VNodeDescriptor{{ID: j, Name: "J"}}})
	if !errors.Is(err, ErrStaleTopology) {
		t.Fatalf("stale digest: %v", err)
	}
}

func TestTOPO2_GenerationMonotonic(t *testing.T) {
	v := NewView(3)
	d, _ := DecodeName("0123456789ABCDEF")
	j, _ := DecodeName("FEDCBA9876543210")
	u, _ := DecodeName("0011223344556677")
	if err := v.Add("D", d); err != nil {
		t.Fatal(err)
	}
	store := NewTopologyStore(v)
	first, err := store.CAS(v.Digest, Delta{Add: []VNodeDescriptor{{ID: j, Name: "J"}}})
	if err != nil {
		t.Fatal(err)
	}
	if first.Generation != v.Generation+1 {
		t.Fatalf("gen=%d want %d", first.Generation, v.Generation+1)
	}
	second, err := store.CAS(first.Digest, Delta{Add: []VNodeDescriptor{{ID: u, Name: "U"}}})
	if err != nil {
		t.Fatal(err)
	}
	if second.Generation != first.Generation+1 {
		t.Fatalf("gen=%d want %d", second.Generation, first.Generation+1)
	}
}

func TestTOPO2_FailedCASDoesNotMutateView(t *testing.T) {
	v := NewView(3)
	d, _ := DecodeName("0123456789ABCDEF")
	j, _ := DecodeName("FEDCBA9876543210")
	if err := v.Add("D", d); err != nil {
		t.Fatal(err)
	}
	store := NewTopologyStore(v)
	before := store.Current()
	stale := before.Digest
	stale[0] ^= 0xff
	if _, err := store.CAS(stale, Delta{Add: []VNodeDescriptor{{ID: j, Name: "J"}}}); !errors.Is(err, ErrStaleTopology) {
		t.Fatal(err)
	}
	if _, err := store.CAS(before.Digest, Delta{Add: []VNodeDescriptor{{ID: d, Name: "E"}}}); err == nil {
		t.Fatal("duplicate id must fail")
	}
	after := store.Current()
	if after.Digest != before.Digest || after.Generation != before.Generation || after.Len() != before.Len() || after.HasName("J") {
		t.Fatal("failed CAS mutated the view")
	}
}

func TestTOPO3_CurrentCannotMutateStore(t *testing.T) {
	v := NewView(1)
	d, _ := DecodeName("0123456789ABCDEF")
	j, _ := DecodeName("FEDCBA9876543210")
	if err := v.Add("D", d); err != nil {
		t.Fatal(err)
	}
	store := NewTopologyStore(v)
	cur := store.Current()
	digest, gen, n := cur.Digest, cur.Generation, cur.Len()
	if err := cur.Add("J", j); err != nil {
		t.Fatal(err)
	}
	cur.Generation = 99
	again := store.Current()
	if again.Digest != digest || again.Generation != gen || again.Len() != n || again.HasName("J") {
		t.Fatal("Current() mutation changed the store")
	}
}

func TestTOPO3_OnlyCASChangesActiveSet(t *testing.T) {
	v := NewView(2)
	d, _ := DecodeName("0123456789ABCDEF")
	j, _ := DecodeName("FEDCBA9876543210")
	u, _ := DecodeName("0011223344556677")
	if err := v.Add("D", d); err != nil {
		t.Fatal(err)
	}
	store := NewTopologyStore(v)
	before := store.Current()
	if err := store.Current().Add("J", j); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CAS([32]byte{1}, Delta{Add: []VNodeDescriptor{{ID: j, Name: "J"}}}); err == nil {
		t.Fatal("bad base must fail")
	}
	mid := store.Current()
	if mid.Digest != before.Digest || mid.Generation != before.Generation || mid.Len() != before.Len() {
		t.Fatal("active set changed without CAS")
	}
	next, err := store.CAS(before.Digest, Delta{Add: []VNodeDescriptor{{ID: u, Name: "U"}}})
	if err != nil {
		t.Fatal(err)
	}
	if next.Len() != 2 || next.Generation != before.Generation+1 || !next.HasName("U") {
		t.Fatal("CAS did not publish the new active set")
	}
	if store.Current().Digest != next.Digest || store.Current().Len() != 2 {
		t.Fatal("store view is not the CAS result")
	}
}

func TestChangedZones(t *testing.T) {
	old := NewView(1)
	d, _ := DecodeName("0123456789ABCDEF")
	j, _ := DecodeName("FEDCBA9876543210")
	_ = old.Add("D", d)
	next, err := Apply(old, Delta{BaseDigest: old.Digest, Add: []VNodeDescriptor{{ID: j, Name: "J"}}})
	if err != nil {
		t.Fatal(err)
	}
	z, _ := ZoneID("colAAAAAAAAAAA", "ab")
	got := Changed(old, next, []ID{z})
	if old.Owner(z) == next.Owner(z) && len(got) != 0 {
		t.Fatal("unchanged zone listed")
	}
	if old.Owner(z) != next.Owner(z) && len(got) != 1 {
		t.Fatal("changed zone missing")
	}
}
