package protocol

import (
	"testing"

	"github.com/indexus/go-indexus-core/internal/testoracle"
)

func TestXORCompareAgreesWithByteDistances(t *testing.T) {
	key, err := ZoneID("colAAAAAAAAAAA", "ab")
	if err != nil {
		t.Fatal(err)
	}
	a, err := DecodeName("0123456789ABCDEF")
	if err != nil {
		t.Fatal(err)
	}
	b, err := DecodeName("FEDCBA9876543210")
	if err != nil {
		t.Fatal(err)
	}
	if XORCompare(key, a, b) != testoracle.XORCompare(key, a, b) {
		t.Fatal("XORCompare diverged from the slow oracle")
	}
}

func TestOwnerMatchesStaticOwner(t *testing.T) {
	var active []ID
	for i := 0; i < 8; i++ {
		name, err := BASE64.RandomName()
		if err != nil {
			t.Fatal(err)
		}
		id, err := DecodeName(name)
		if err != nil {
			t.Fatal(err)
		}
		active = append(active, id)
	}
	z, err := ZoneID("colAAAAAAAAAAA", "ab")
	if err != nil {
		t.Fatal(err)
	}
	got, err := Owner(active, z)
	if err != nil {
		t.Fatal(err)
	}
	if got != testoracle.OwnerSlow(z, active) {
		t.Fatal("Owner diverged from the slow oracle")
	}
	again, err := Owner(active, z)
	if err != nil {
		t.Fatal(err)
	}
	if again != got {
		t.Fatal("Owner is not deterministic")
	}
}

func TestZoneKeyParentAndAncestor(t *testing.T) {
	child, err := NewZoneKey("demo", "aa")
	if err != nil {
		t.Fatal(err)
	}
	parent, ok := child.Parent()
	if !ok {
		t.Fatal("expected parent")
	}
	if !parent.IsAncestorOf(child) {
		t.Fatal("parent must cover child")
	}
	if child.IsAncestorOf(parent) {
		t.Fatal("child must not cover parent")
	}
	sib, err := NewZoneKey("demo", "ab")
	if err != nil {
		t.Fatal(err)
	}
	if child.IsAncestorOf(sib) {
		t.Fatal("siblings are independent")
	}
}

func TestOwnerEmptyMembership(t *testing.T) {
	if _, err := Owner(nil, Zero); err == nil {
		t.Fatal("expected empty membership error")
	}
}
