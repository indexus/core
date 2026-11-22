package mesh

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

func unitZone(t *testing.T, collection, location string) tree.ZoneKey {
	t.Helper()
	z, err := tree.NewZoneKey(collection, location)
	if err != nil {
		t.Fatal(err)
	}
	return z
}

// FLIP-UNIT: deeper zones come in earlier levels, so a parent flips after
// every child (ZONE-2); a unit holds at most size zones of one depth.
func TestFlipUnitsPutChildrenBeforeParentsInBoundedUnits(t *testing.T) {
	const a, b = "collection-0000a", "collection-0000b"
	var zones []tree.ZoneKey
	for _, location := range []string{"A", "AB", "ABC", "ABD", "ABE", "AC"} {
		zones = append(zones, unitZone(t, a, location))
	}
	zones = append(zones, unitZone(t, b, "ABC"), unitZone(t, a, ""))
	levels := flipUnits(zones, nil, 2)
	seen := map[tree.Key]int{}
	total := 0
	for level, units := range levels {
		for _, unit := range units {
			if len(unit) == 0 || len(unit) > 2 {
				t.Fatalf("a unit of %d zones, at most 2 asked", len(unit))
			}
			for _, z := range unit {
				if zoneDepth(z) != zoneDepth(unit[0]) {
					t.Fatalf("unit mixes depths: %+v", unit)
				}
				seen[z.Key()] = level
				total++
			}
		}
	}
	if total != len(zones) || len(seen) != len(zones) {
		t.Fatalf("%d zones planned (%d distinct), %d given", total, len(seen), len(zones))
	}
	for _, child := range zones {
		for _, parent := range zones {
			if parent.IsAncestorOf(child) && seen[parent.Key()] <= seen[child.Key()] {
				t.Fatalf("parent %q flips at level %d, its child %q at level %d", parent.Location, seen[parent.Key()], child.Location, seen[child.Key()])
			}
		}
	}
}

// FLIP-UNIT: within a level the most written unit goes first.
func TestFlipUnitsPutTheMostWrittenUnitFirst(t *testing.T) {
	const c = "collection-0000a"
	var zones []tree.ZoneKey
	for _, location := range []string{"AA", "AB", "BA", "BB", "CA", "CB"} {
		zones = append(zones, unitZone(t, c, location))
	}
	heat := func(k tree.Key) int64 {
		if k.Location == "CA" {
			return 9
		}
		if k.Location == "BB" {
			return 4
		}
		return 0
	}
	levels := flipUnits(zones, heat, 2)
	if len(levels) != 1 || len(levels[0]) != 3 {
		t.Fatalf("levels: %+v", levels)
	}
	if got := levels[0][0][0].Location + levels[0][1][0].Location + levels[0][2][0].Location; got != "CABAAA" {
		t.Fatalf("units start at %s, want the hottest first (CA, BA, AA)", got)
	}
}

// FLIP-UNIT: a join flips in small units, several in flight, and no request
// of the final phase carries more than one unit's zones.
func TestJoinFlipsInBoundedUnitsSideBySide(t *testing.T) {
	t.Parallel()
	net, source, target := streamFixture(t, 400)
	source.FlipUnitZones, source.FlipUnitsInFlight = 16, 4
	var mu sync.Mutex
	largest, open, widest, units := 0, 0, 0, 0
	net.before = func(request Request) error {
		mu.Lock()
		defer mu.Unlock()
		switch request.Kind {
		case "stage-zone":
			n := len(request.Seals)
			if request.Transfer != nil {
				n = max(n, len(request.Transfer.Snapshots))
			}
			largest = max(largest, n)
			open++
			widest = max(widest, open)
			units++
		case "install-zone":
			largest = max(largest, len(request.ZoneTransfers))
		}
		return nil
	}
	net.after = func(request Request) error {
		if request.Kind == "install-zone" {
			mu.Lock()
			open--
			mu.Unlock()
		}
		return nil
	}
	ctx := context.Background()
	if err := target.Join(ctx); err != nil {
		t.Fatal(err)
	}
	if largest > 16 {
		t.Fatalf("a request of the final phase carried %d zones, a unit is 16", largest)
	}
	if units < 400/16 {
		t.Fatalf("%d units for 400 zones of 16", units)
	}
	if widest < 2 || widest > 4 {
		t.Fatalf("%d units in flight at most, want 2 to 4", widest)
	}
	// Every zone has one writer, the target, and kept its record.
	for i := range 400 {
		collection := fmt.Sprintf("collection-%05d", i)
		record := storage.Record{Collection: collection, Location: "aa", ID: "after"}
		if _, err := source.Handle(ctx, Request{Kind: "write", RequestID: fmt.Sprintf("after-%04d", i), Record: &record}); err != nil {
			t.Fatalf("write after the join, zone %d: %v", i, err)
		}
	}
	snaps, err := target.Query(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rows := 0
	for _, snap := range snaps {
		rows += len(snap.Records)
	}
	if rows != 800 {
		t.Fatalf("%d rows after the join, want 800 (400 before, 400 after)", rows)
	}
}

func TestAdaptiveUnitSizerAIMDAndDeadband(t *testing.T) {
	t.Parallel()
	s := newAdaptiveUnit(0)
	if got := s.Current(); got != 64 {
		t.Fatalf("initial size = %d, want 64", got)
	}
	// Fast cutovers (< 75 ms) double smoothly up to flipUnitMaxZones (2048).
	for _, want := range []int{128, 256, 512, 1024, 2048, 2048} {
		s.Observe(30 * time.Millisecond)
		if got := s.Current(); got != want {
			t.Fatalf("after fast cutover: got %d, want %d", got, want)
		}
	}
	// Inside the hysteresis deadband [75 ms, 300 ms], size stays steady (zero oscillation).
	for _, held := range []time.Duration{75 * time.Millisecond, 150 * time.Millisecond, 300 * time.Millisecond} {
		s.Observe(held)
		if got := s.Current(); got != 2048 {
			t.Fatalf("deadband (%v) changed size to %d, want 2048", held, got)
		}
	}
	// Slow cutovers (> 300 ms) halve smoothly down to flipUnitMinZones (16).
	for _, want := range []int{1024, 512, 256, 128, 64, 32, 16, 16} {
		s.Observe(500 * time.Millisecond)
		if got := s.Current(); got != want {
			t.Fatalf("after slow cutover: got %d, want %d", got, want)
		}
	}
	// Explicit override remains fixed regardless of observed latency.
	fixed := newAdaptiveUnit(48)
	fixed.Observe(5 * time.Millisecond)
	fixed.Observe(5 * time.Second)
	if got := fixed.Current(); got != 48 {
		t.Fatalf("fixed override changed to %d, want 48", got)
	}
}
