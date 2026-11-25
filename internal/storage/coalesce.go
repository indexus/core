package storage

import (
	"bytes"
	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
	"slices"
)

// CoalesceLocalRights prepares the whole geometric plan without the disk's
// writer lock. Two actual sibling rights become one fresh local right; no
// receipt history or global membership validation is involved. Only one short
// metadata commit is attempted. Concurrent control progress makes maintenance
// retry on its next tick, never blocks a handoff waiting for convergence.
func (s *Store) CoalesceLocalRights() error {
	var state CausalState
	var expected []byte
	var self causal.Owner
	if e := s.view(func(tx *Tx) error {
		var e error
		state, expected, e = readCausalControlVersion(tx)
		expected = bytes.Clone(expected)
		self = causal.Owner{VNode: s.node, Storage: storageID(tx)}
		return e
	}); e != nil {
		return e
	}
	pinned := map[causal.Digest]bool{}
	for _, t := range state.Transfers {
		if t.Cession.Source.Owner == self && t.Phase < causal.TransferInstalled {
			pinned[t.Cession.Input.ID] = true
		}
	}
	available := map[tree.Region]causal.Right{}
	queue := make([]causal.Right, 0, len(state.Permissions.Native))
	for _, r := range state.Permissions.Native {
		if !pinned[r.ID] {
			available[r.Region] = r
			queue = append(queue, r)
		}
	}
	slices.SortFunc(queue, func(a, b causal.Right) int {
		if c := bytes.Compare(a.Region.Mask[:], b.Region.Mask[:]); c != 0 {
			return c
		}
		return bytes.Compare(a.Region.Value[:], b.Region.Value[:])
	})
	planned := state.Permissions
	changed := false
	for cursor := 0; cursor < len(queue); cursor++ {
		r := queue[cursor]
		if current, ok := available[r.Region]; !ok || current.ID != r.ID {
			continue
		}
		found := false
		for i, mask := range r.Region.Mask {
			for bit := byte(128); bit != 0; bit >>= 1 {
				if mask&bit == 0 {
					continue
				}
				sibling := r.Region
				sibling.Value[i] ^= bit
				other, ok := available[sibling]
				if !ok {
					continue
				}
				var merged causal.Right
				var e error
				planned, merged, e = planned.Coalesce(s.cluster, r.ID, other.ID, self)
				if e != nil {
					return e
				}
				delete(available, r.Region)
				delete(available, sibling)
				available[merged.Region] = merged
				queue = append(queue, merged)
				changed, found = true, true
				break
			}
			if found {
				break
			}
		}
	}
	if !changed {
		return nil
	}
	return s.updateCausal(func(tx *Tx, current CausalState) error {
		if !bytes.Equal(controlVersion(tx), expected) {
			return ErrNotReady
		}
		current.Permissions = planned
		return writeCausal(tx, current)
	})
}
