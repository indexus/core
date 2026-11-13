package protocol

import (
	"testing"

	"github.com/indexus/go-indexus-core/internal/tree"
)

func TestZONE2_FreezeLevelsOrder(t *testing.T) {
	parent, _ := tree.NewZoneKey("Demo000000000000", "a")
	c1, _ := tree.NewZoneKey("Demo000000000000", "aa")
	c2, _ := tree.NewZoneKey("Demo000000000000", "ab")
	d := BuildDAG([]*Move{NewMove(parent, "D", "J"), NewMove(c1, "D", "J"), NewMove(c2, "D", "J")})
	levels := d.FreezeLevels()
	if len(levels) < 2 {
		t.Fatalf("levels=%d want parent after leaves", len(levels))
	}
	for _, m := range levels[0] {
		if m.Zone.Location == "a" {
			t.Fatal("parent froze in the leaf wave")
		}
	}
	found := false
	for _, m := range levels[len(levels)-1] {
		if m.Zone.Location == "a" {
			found = true
		}
	}
	if !found {
		t.Fatal("parent missing from the last freeze wave")
	}
}

func TestFreezeLevelsKeepsEveryAncestorInALaterWave(t *testing.T) {
	var moves []*Move
	for _, location := range []string{"a", "aa", "aaa", "aaaa", "aaab", "ab", "aba", "b"} {
		zone, err := tree.NewZoneKey("Demo000000000000", location)
		if err != nil {
			t.Fatal(err)
		}
		moves = append(moves, NewMove(zone, "D", "J"))
	}
	dag := BuildDAG(moves)
	for attempt := 0; attempt < 128; attempt++ {
		waves := make(map[tree.Key]int)
		for wave, level := range dag.FreezeLevels() {
			for _, move := range level {
				if _, duplicate := waves[move.Zone.Key()]; duplicate {
					t.Fatal("move occurs in multiple waves")
				}
				waves[move.Zone.Key()] = wave
			}
		}
		if len(waves) != len(moves) {
			t.Fatalf("scheduled %d of %d moves", len(waves), len(moves))
		}
		for _, parent := range moves {
			for _, child := range moves {
				if parent.Zone.IsAncestorOf(child.Zone) && waves[parent.Zone.Key()] <= waves[child.Zone.Key()] {
					t.Fatalf("ancestor %s wave %d must follow %s wave %d", parent.Zone.Location, waves[parent.Zone.Key()], child.Zone.Location, waves[child.Zone.Key()])
				}
			}
		}
	}
}
