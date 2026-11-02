package protocol

import (
	"errors"
	"testing"
)

func TestRoleFromView_IgnoresVolatileDonorMemory(t *testing.T) {
	d := SetBit(ID{}, 95, 1)
	j := SetBit(ID{}, 0, 1)
	old := NewView(1)
	_ = old.Add("D", d)
	z := j
	if RoleFromView(old, z, d) != RoleActiveOwner {
		t.Fatal("donor owns before CAS")
	}
	next, err := Extend(old, VNodeDescriptor{ID: j, Name: "J"})
	if err != nil {
		t.Fatal(err)
	}
	store := NewTopologyStore(next)
	view := store.Current()
	if RoleFromView(view, z, d) == RoleActiveOwner {
		t.Fatal("must not recover as donor after topology CAS")
	}
	if RoleFromView(view, z, j) != RoleActiveOwner {
		t.Fatal("join is the owner after CAS")
	}
}

func TestResolveIntent_IdempotentAfterCAS(t *testing.T) {
	d := SetBit(ID{}, 95, 1)
	j := SetBit(ID{}, 0, 1)
	old := NewView(1)
	_ = old.Add("D", d)
	store := NewTopologyStore(old)
	intent := Intent{
		Component:  "c1",
		BaseDigest: old.Digest,
		Delta:      Delta{Add: []VNodeDescriptor{{ID: j, Name: "J"}}},
	}
	st, err := ResolveIntent(store, intent)
	if err != nil || st != IntentCommitted {
		t.Fatalf("st=%s err=%v", st, err)
	}
	st, err = ResolveIntent(store, intent)
	if err != nil || st != IntentCommitted {
		t.Fatalf("second resolve st=%s err=%v", st, err)
	}
}

func TestREC1_CrashAfterIntentRecoversCommittedDecision(t *testing.T) {
	d, j := bitID(95), bitID(0)
	old := NewView(1)
	if err := old.Add("D", d); err != nil {
		t.Fatal(err)
	}
	preview, err := Extend(old, VNodeDescriptor{ID: j, Name: "J"})
	if err != nil {
		t.Fatal(err)
	}
	zone := bitID(94)
	if preview.Owner(zone) == old.Owner(zone) {
		zone = j
	}
	if preview.Owner(zone) == d {
		t.Fatal("fixture join does not capture a zone")
	}
	comp, err := NewComponent("c1", old, Delta{BaseDigest: old.Digest, Add: []VNodeDescriptor{{ID: j, Name: "J"}}})
	if err != nil {
		t.Fatal(err)
	}
	comp.IntentPersisted = true
	if err := comp.Abort(); !errors.Is(err, ErrIntentSealed) {
		t.Fatalf("abort after intent: %v", err)
	}
	intent := comp.BuildIntent()

	recovered := NewTopologyStore(old)
	st, err := ResolveIntent(recovered, intent)
	if err != nil || st != IntentCommitted {
		t.Fatalf("recover st=%s err=%v", st, err)
	}
	view := recovered.Current()
	if !view.HasName("J") || RoleFromView(view, zone, d) == RoleActiveOwner {
		t.Fatal("recovery left the donor as owner")
	}
	if RoleFromView(view, zone, j) != RoleActiveOwner {
		t.Fatal("recovery did not install the committed owner")
	}
	gen := view.Generation
	st, err = ResolveIntent(recovered, intent)
	if err != nil || st != IntentCommitted || recovered.Current().Generation != gen {
		t.Fatalf("replay st=%s gen=%d err=%v", st, recovered.Current().Generation, err)
	}

	// The CAS already landed, then the process died before recording the status.
	already := NewTopologyStore(preview)
	st, err = ResolveIntent(already, intent)
	if err != nil || st != IntentCommitted || already.Current().Generation != preview.Generation {
		t.Fatalf("already-applied st=%s err=%v", st, err)
	}

	// A newer topology wins. The outcome is superseded, not a pending third state.
	other := bitID(1)
	moved, err := Extend(old, VNodeDescriptor{ID: other, Name: "U"})
	if err != nil {
		t.Fatal(err)
	}
	stale := NewTopologyStore(moved)
	st, err = ResolveIntent(stale, intent)
	if err != nil || st != IntentSuperseded {
		t.Fatalf("stale st=%s err=%v", st, err)
	}
	if st == IntentPending || stale.Current().HasName("J") {
		t.Fatal("stale intent stayed pending or was applied")
	}
}
