package storage

import (
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
)

func TestReadDelegationOverlayKeepsPartialReturnsAndCoalesces(t *testing.T) {
	s := openTestData(t, filepath.Join(t.TempDir(), "store"), "A")
	defer s.Close()
	b := causal.Holder{VNode: "B", Storage: "disk-B", Host: "B"}
	c := causal.Holder{VNode: "C", Storage: "disk-C", Host: "C"}
	var want [256]causal.Holder
	for step, change := range []struct {
		region tree.Region
		holder *causal.Holder
	}{
		{tree.Region{}, &b},
		{tree.Region{Mask: tree.ID{128}}, &c},
		{tree.Region{Mask: tree.ID{192}, Value: tree.ID{64}}, nil},
		{tree.Region{Mask: tree.ID{128}}, &b},
	} {
		if err := s.update(func(tx *Tx) error { return replaceReadDelegation(tx, change.region, change.holder, causal.Digest{}) }); err != nil {
			t.Fatal(err)
		}
		for i := range want {
			if change.region.Contains(tree.ID{byte(i)}) {
				want[i] = causal.Holder{}
				if change.holder != nil {
					want[i] = *change.holder
				}
			}
		}
		if err := s.view(func(tx *Tx) error {
			delegations, err := readDelegations(tx)
			if err != nil {
				return err
			}
			for i, expected := range want {
				var got causal.Holder
				for _, d := range delegations {
					if d.Region.Contains(tree.ID{byte(i)}) {
						if got.Valid() {
							t.Fatalf("step=%d: overlapping delegates at %d", step, i)
						}
						got = d.Holder
					}
				}
				if got != expected {
					t.Fatalf("step=%d key=%d: got %+v want %+v", step, i, got, expected)
				}
			}
			if step == 3 && (len(delegations) != 1 || delegations[0].Region != (tree.Region{})) {
				t.Fatal("identical sibling successors did not coalesce")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func (s *handoffSchedule) checkReadDelegations() {
	byHolder := map[causal.Holder]int{}
	directory := make([][]readDelegation, len(s.nodes))
	for i, n := range s.nodes {
		byHolder[n.holder] = i
		s.must(n.store.view(func(tx *Tx) error {
			var err error
			directory[i], err = readDelegations(tx)
			return err
		}))
	}
	for cell, zone := range s.zones {
		for start := range s.nodes {
			at, followed := start, false
			seen := map[int]bool{}
			for {
				if seen[at] {
					s.t.Fatalf("seed=%d cell=%d: successor cycle from %d", s.seed, cell, start)
				}
				seen[at] = true
				var next causal.Holder
				for _, d := range directory[at] {
					if d.Region.Contains(zone.ID) {
						if next.Valid() {
							s.t.Fatal("overlapping read successors")
						}
						next = d.Holder
					}
				}
				if !next.Valid() {
					if followed && at != s.owners[cell] {
						s.t.Fatalf("seed=%d cell=%d: successor from %d ends at %d, owner %d", s.seed, cell, start, at, s.owners[cell])
					}
					break
				}
				i, ok := byHolder[next]
				if !ok {
					s.t.Fatal("unknown directory successor")
				}
				at, followed = i, true
			}
		}
	}
}
