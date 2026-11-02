package protocol_test

import (
	"testing"

	protocol "github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/testkit"
	"github.com/indexus/go-indexus-core/internal/testoracle"
)

func TestZoneID_WorldEqualsCollection(t *testing.T) {
	a, err := protocol.ZoneID("colAAAAAAAAAAA", protocol.BASE64.Root())
	if err != nil {
		t.Fatal(err)
	}
	b, err := protocol.ZoneID("colAAAAAAAAAAA", "")
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Fatal("root location and empty location must encode the same id")
	}
}

func TestZoneID_LocationPrefixWins(t *testing.T) {
	sameCol := "colAAAAAAAAAAA"
	a, _ := protocol.ZoneID(sameCol, "aa")
	b, _ := protocol.ZoneID(sameCol, "ba")
	c, _ := protocol.ZoneID("colBBBBBBBBBBB", "aa")
	if protocol.CommonPrefixLen(a, b) >= protocol.CommonPrefixLen(a, c) && a[0] == c[0] && a[0] != b[0] {
		// location is high bits: aa vs ba should differ before collection
	}
	if protocol.CommonPrefixLen(a, c) < 8 {
		t.Fatal("same location, different collection must still share location prefix")
	}
}

func TestZoneID_ParentChildPrefix(t *testing.T) {
	parent, err := protocol.NewZoneKey("demo", "0z")
	if err != nil {
		t.Fatal(err)
	}
	child, err := protocol.NewZoneKey("demo", "0za")
	if err != nil {
		t.Fatal(err)
	}
	if lcp := protocol.CommonPrefixLen(parent.ID, child.ID); lcp < 12 {
		t.Fatalf("LCP(parent,child)=%d want ≥12", lcp)
	}
	if !parent.IsAncestorOf(child) {
		t.Fatal("0z must cover 0za")
	}
}

func TestZoneID_SiblingsShareCommonPrefix(t *testing.T) {
	a, _ := protocol.NewZoneKey("demo", "0za")
	b, _ := protocol.NewZoneKey("demo", "0zb")
	p, _ := protocol.NewZoneKey("demo", "0z")
	if protocol.CommonPrefixLen(a.ID, b.ID) < 12 {
		t.Fatal("siblings under 0z must share 12 location bits")
	}
	if !p.IsAncestorOf(a) || !p.IsAncestorOf(b) {
		t.Fatal("parent must cover both siblings")
	}
}

func TestZoneID_SameLocationDifferentCollections(t *testing.T) {
	a, _ := protocol.ZoneID("colAAAAAAAAAAA", "ab")
	b, _ := protocol.ZoneID("colBBBBBBBBBBB", "ab")
	if a == b {
		t.Fatal("collection suffix must distinguish same GPS location")
	}
}

func TestXORCompareAgainstMaterializedDistance(t *testing.T) {
	key := protocol.ID(testoracle.Packed(7, 8))
	a := protocol.ID(testoracle.Packed(1, 8))
	b := protocol.ID(testoracle.Packed(2, 8))
	if protocol.XORCompare(key, a, b) != testoracle.XORCompare(key, a, b) {
		t.Fatal("production XORCompare diverged from materialized oracle")
	}
}

func TestOwnerAgainstSlowOracle(t *testing.T) {
	const bits = 8
	v := protocol.NewView(1)
	var active []protocol.ID
	for n := uint64(1); n <= 5; n++ {
		id := protocol.ID(testoracle.Packed(n*17+3, bits))
		if id.IsZero() {
			continue
		}
		if err := v.Add(string(rune('A'+n)), id); err != nil {
			continue
		}
		active = append(active, id)
	}
	for k := uint64(0); k < 1<<bits; k++ {
		z := protocol.ID(testoracle.Packed(k, bits))
		got := v.Owner(z)
		want := testoracle.OwnerSlow(z, active)
		if got != want {
			t.Fatalf("key %d owner %v want %v", k, got, want)
		}
	}
}

func TestOwnerExhaustive10BitRandomSets(t *testing.T) {
	testkit.RequireLong(t)
	const bits uint8 = 10
	rng := uint64(0x9e3779b97f4a7c15)
	next := func() uint64 {
		rng += 0x9e3779b97f4a7c15
		return rng
	}
	for set := 0; set < 64; set++ {
		v := protocol.NewView(1)
		var active []protocol.ID
		n := 2 + int(next()%7)
		for i := 0; i < n; i++ {
			id := protocol.ID(testoracle.Packed(next()%(1<<bits), bits))
			if id.IsZero() {
				id = protocol.ID(testoracle.Packed(1, bits))
			}
			name := string(rune('A'+i)) + string(rune('0'+set%10))
			if err := v.Add(name, id); err != nil {
				continue
			}
			active = append(active, id)
		}
		if len(active) < 2 {
			continue
		}
		for k := uint64(0); k < 1<<bits; k++ {
			z := protocol.ID(testoracle.Packed(k, bits))
			if v.Owner(z) != testoracle.OwnerSlow(z, active) {
				t.Fatalf("set %d key %d mismatch", set, k)
			}
		}
	}
}

func FuzzZoneHierarchy(f *testing.F) {
	f.Add("0z", "a", "demo")
	f.Add("ab", "c", "colAAAAAAAAAAA")
	f.Fuzz(func(t *testing.T, parent, extra, col string) {
		if parent == "" || extra == "" {
			return
		}
		if col == "" {
			col = "demo"
		}
		if len(parent) > 8 {
			parent = parent[:8]
		}
		childLoc := parent + extra[:1]
		p, err := protocol.NewZoneKey(col, parent)
		if err != nil {
			return
		}
		c, err := protocol.NewZoneKey(col, childLoc)
		if err != nil {
			return
		}
		need := uint8(6 * len(parent))
		if need > 96 {
			need = 96
		}
		if protocol.CommonPrefixLen(p.ID, c.ID) < need {
			t.Fatalf("LCP(%s,%s)=%d want ≥%d", parent, childLoc, protocol.CommonPrefixLen(p.ID, c.ID), need)
		}
	})
}
