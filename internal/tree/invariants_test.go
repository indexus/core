package tree

import (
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

func TestTOPO1_SameActiveSetSameOwner(t *testing.T) {
	d, j := bitID(95), bitID(0)
	a := mustView(t, VNodeDescriptor{ID: d, Name: "D"}, VNodeDescriptor{ID: j, Name: "J"})
	b := mustView(t, VNodeDescriptor{ID: j, Name: "J"}, VNodeDescriptor{ID: d, Name: "D"})
	z := bitID(94)
	if a.Owner(z) != b.Owner(z) || a.Owner(z) != testoracle.OwnerSlow(z, []ID{d, j}) {
		t.Fatal("same V_active produced different owners")
	}
}

func bitID(bit uint8) ID {
	return SetBit(ID{}, bit, 1)
}

func mustView(t *testing.T, pairs ...VNodeDescriptor) *View {
	t.Helper()
	v := NewView(1)
	for _, d := range pairs {
		if err := v.Add(d.Name, d.ID); err != nil {
			t.Fatal(err)
		}
	}
	return v
}
