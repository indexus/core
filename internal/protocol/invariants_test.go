package protocol

import (
	"errors"
	"testing"

	"github.com/indexus/go-indexus-core/internal/testoracle"
)

func TestID1_ZoneIDIs96Bits(t *testing.T) {
	id, err := ZoneID("colAAAAAAAAAAA", "ab")
	if err != nil {
		t.Fatal(err)
	}
	if len(id) != Size {
		t.Fatalf("width %d", len(id))
	}
}

func TestID1_VNodeEncodeDecodeRoundTrip(t *testing.T) {
	id := bitID(3)
	back, err := DecodeName(EncodeName(id))
	if err != nil {
		t.Fatal(err)
	}
	if back != id {
		t.Fatalf("round trip %v want %v", back, id)
	}
}

func TestTOPO_CurrentCannotMutateStore(t *testing.T) {
	id := bitID(1)
	v := NewView(1)
	if err := v.Add("A", id); err != nil {
		t.Fatal(err)
	}
	store := NewTopologyStore(v)
	cur := store.Current()
	cur.Active = nil
	cur.Digest[0] = 1
	if cur.byName != nil {
		delete(cur.byName, "A")
	}
	again := store.Current()
	if again.Len() != 1 || again.NameOf(id) != "A" {
		t.Fatal("Current() handed out a mutable view")
	}
}

func TestTOPO1_SameActiveSetSameOwner(t *testing.T) {
	d, j := bitID(95), bitID(0)
	a := mustView(t, VNodeDescriptor{ID: d, Name: "D"}, VNodeDescriptor{ID: j, Name: "J"})
	b := mustView(t, VNodeDescriptor{ID: j, Name: "J"}, VNodeDescriptor{ID: d, Name: "D"})
	z := bitID(94)
	if a.Owner(z) != b.Owner(z) || a.Owner(z) != testoracle.OwnerSlow(z, []ID{d, j}) {
		t.Fatal("same V_active produced different owners")
	}
}

func TestEXP1_W1NoSideEffects(t *testing.T) {
	view := mustView(t, VNodeDescriptor{ID: bitID(95), Name: "D"})
	before := view.Digest
	in := HotInput{Current: view, Donor: bitID(95)}
	if _, err := PlanSkeletonRefine(in); !errors.Is(err, ErrNotWired) {
		t.Fatalf("refine: %v", err)
	}
	if _, err := PlanSkeletonMerge(in); !errors.Is(err, ErrNotWired) {
		t.Fatalf("merge: %v", err)
	}
	if view.Digest != before || view.Len() != 1 {
		t.Fatal("W1 changed the view")
	}
}

func TestEXP1_BalloonNoSideEffects(t *testing.T) {
	view := mustView(t, VNodeDescriptor{ID: bitID(95), Name: "D"})
	before := view.Digest
	_, err := PlanBalloon(BalloonSnapshot{
		View:         view,
		MemberDigest: view.Digest,
		Hosts:        map[VNodeID]MachineID{bitID(95): "m1"},
		Offers:       []ResourceOffer{{MachineID: "m1", AvailableDisk: 1_000, AvailableWrite: 100}},
	}, BalloonConfig{TargetBytes: 100, TargetWrites: 10})
	if err != nil && !errors.Is(err, ErrNoBetterConfiguration) {
		t.Fatalf("balloon: %v", err)
	}
	if view.Digest != before || view.Len() != 1 {
		t.Fatal("balloon changed the view")
	}
}

func TestAUTO1_NoPressureIsNoop(t *testing.T) {
	if got := EvaluateMachine(MachineState{}); got.Kind != KindNone {
		t.Fatalf("kind=%v", got.Kind)
	}
}
