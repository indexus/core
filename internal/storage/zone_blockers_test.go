package storage

import (
	"math/rand"
	"testing"

	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// zoneBlockers answers exactly what scanning the MigrationSet with
// IsAncestorOf answered (ZONE-2), roots and aliased prefixes included, while
// zones flip one by one.
func TestZoneBlockersMatchTheScan(t *testing.T) {
	scan := func(zones map[string]ZoneState, parent protocol.ZoneKey) bool {
		for _, st := range zones {
			if parent.IsAncestorOf(st.Zone) && !st.Transferred {
				return false
			}
		}
		return true
	}
	rng := rand.New(rand.NewSource(1))
	letters := []string{"A", "B", "g"}
	location := func() string {
		switch rng.Intn(6) {
		case 0:
			return tree.BASE64.Root()
		case 1:
			return ""
		}
		loc := ""
		for range 1 + rng.Intn(4) {
			loc += letters[rng.Intn(len(letters))]
		}
		return loc
	}
	for round := range 200 {
		zones := map[string]ZoneState{}
		for range 1 + rng.Intn(40) {
			z := protocol.ZoneKey{Collection: []string{"c1", "c2"}[rng.Intn(2)], Location: location()}
			zones[sealKey(z)] = ZoneState{Zone: z, Transferred: rng.Intn(3) == 0}
		}
		blockers := newZoneBlockers(zones)
		for step := range 30 {
			parent := protocol.ZoneKey{Collection: []string{"c1", "c2"}[rng.Intn(2)], Location: location()}
			if got, want := blockers.ready(parent), scan(zones, parent); got != want {
				t.Fatalf("round %d step %d: ready(%q/%q)=%v, scan says %v", round, step, parent.Collection, parent.Location, got, want)
			}
			for k, st := range zones { // flip one untransferred zone
				if !st.Transferred {
					st.Transferred = true
					zones[k] = st
					blockers.transferred(st.Zone)
					break
				}
			}
		}
	}
}
