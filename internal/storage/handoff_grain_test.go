package storage

import (
	"context"
	"fmt"
	"testing"

	"github.com/indexus/go-indexus-core/internal/tree"
)

func TestHandoffGrainBoundsKeysWithoutReadingPayloads(t *testing.T) {
	s, _ := routingStore(t)
	var rows []Record
	for i := range 2048 {
		rows = append(rows, Record{Collection: fmt.Sprintf("collection-%05d", i), Location: "aa", ID: "seed"})
	}
	if err := s.SeedLocalRecords(rows); err != nil {
		t.Fatal(err)
	}
	whole := tree.Region{}
	grain, err := s.HandoffGrain(context.Background(), whole, 64)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, row := range rows {
		z, err := tree.NewZoneKey(row.Collection, row.Location)
		if err != nil {
			t.Fatal(err)
		}
		if grain.Contains(z.ID) {
			count++
		}
	}
	if count == 0 || count > 64 || grain == whole {
		t.Fatalf("grain contains %d zones: %+v", count, grain)
	}
	coverage := append(whole.Subtract(grain), grain)
	if !tree.CoversRegions(whole, coverage) {
		t.Fatal("lost empty authority space during subdivision")
	}
	for i, a := range coverage {
		for j, b := range coverage {
			if i < j {
				if _, overlap := a.Intersect(b); overlap {
					t.Fatal("overlapping residual authority")
				}
			}
		}
	}
	// Advice must not fence or create a transfer, and an empty region stays whole.
	for _, row := range rows[:2] {
		if _, err := s.Write("after-plan-"+row.Collection, row); err != nil {
			t.Fatal(err)
		}
	}
	empty := tree.Point(tree.ID{255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255})
	if got, err := s.HandoffGrain(context.Background(), empty, 64); err != nil || got != empty {
		t.Fatalf("empty region changed: %v %v", got, err)
	}
}
