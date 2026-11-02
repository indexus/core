package protocol

import (
	"testing"
)

func TestSelectReliefStopsAtHotLeaves(t *testing.T) {
	p, _ := NewZoneKey("demo", "@")
	c1, _ := NewZoneKey("demo", "a")
	c2, _ := NewZoneKey("demo", "b")
	l1, _ := NewZoneKey("demo", "aa")
	l2, _ := NewZoneKey("demo", "ab")
	l3, _ := NewZoneKey("demo", "ba")
	l4, _ := NewZoneKey("demo", "bb")
	got := SelectRelief([]Heat{
		{Zone: p, Writes: 0},
		{Zone: c1, Writes: 0},
		{Zone: c2, Writes: 0},
		{Zone: l1, Writes: 25000},
		{Zone: l2, Writes: 17000},
		{Zone: l3, Writes: 22000},
		{Zone: l4, Writes: 8000},
	}, 76000, 50000)
	if len(got) != 2 {
		t.Fatalf("selected %d zones, want L1 and L3", len(got))
	}
	seen := map[string]bool{}
	for _, z := range got {
		seen[z.Location] = true
	}
	if !seen["aa"] || !seen["ba"] {
		t.Fatalf("want aa and ba, got %v", got)
	}
	if seen["ab"] || seen["bb"] || seen["a"] || seen["b"] || seen["@"] {
		t.Fatal("must not peel L2, L4, or parents once pressure is resolved")
	}
}

func TestSelectReliefEmptyWhenAlreadyUnderTarget(t *testing.T) {
	l1, _ := NewZoneKey("demo", "aa")
	if got := SelectRelief([]Heat{{Zone: l1, Writes: 10}}, 40, 50); len(got) != 0 {
		t.Fatalf("got %v", got)
	}
}
