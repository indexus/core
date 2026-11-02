package protocol

import (
	"math/rand"
	"testing"
)

func TestAssignHostsSeparatesHotSiblings(t *testing.T) {
	l1, _ := NewZoneKey("demo", "aa")
	l2, _ := NewZoneKey("demo", "ab")
	if !Siblings(l1, l2) {
		t.Fatal("aa and ab must be siblings")
	}
	offers := []Offer{
		{MachineID: "M1", AvailableDisk: 100, AvailableWrite: 80, AvailableNetwork: 10},
		{MachineID: "M2", AvailableDisk: 90, AvailableWrite: 70, AvailableNetwork: 10},
	}
	hosts := AssignHosts(offers, []ZoneKey{l1, l2})
	if hosts[0] == "" || hosts[1] == "" {
		t.Fatal("missing assignment")
	}
	if hosts[0] == hosts[1] {
		t.Fatalf("hot siblings co-located on %s", hosts[0])
	}
}

func TestScoreOfferBeatsNaiveDiskOnRandomOffers(t *testing.T) {
	l1, _ := NewZoneKey("demo", "aa")
	l2, _ := NewZoneKey("demo", "ab")
	rng := rand.New(rand.NewSource(21))
	naiveColoc := 0
	scoredColoc := 0
	const n = 1000
	for i := 0; i < n; i++ {
		offers := make([]Offer, 8)
		for j := range offers {
			offers[j] = Offer{
				MachineID:        MachineID(string(rune('A' + j))),
				AvailableDisk:    int64(1 + rng.Intn(100)),
				AvailableWrite:   int64(1 + rng.Intn(100)),
				AvailableNetwork: int64(rng.Intn(50)),
			}
		}
		best, ok := BestDiskHost(offers)
		if !ok {
			t.Fatal("no disk offer")
		}
		naive := []MachineID{best.MachineID, best.MachineID}
		if naive[0] == naive[1] {
			naiveColoc++
		}
		got := AssignHosts(offers, []ZoneKey{l1, l2})
		if got[0] == got[1] {
			scoredColoc++
		}
	}
	if naiveColoc != n {
		t.Fatalf("naive baseline should always co-locate two independent picks of the same max-disk host: %d", naiveColoc)
	}
	if scoredColoc > n/50 {
		t.Fatalf("sibling co-location %d/%d too high", scoredColoc, n)
	}
}
