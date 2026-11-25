package storage

import (
	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// PartitionRight is a local same-owner change, before any receiver admission.
// It moves no bytes, freezes no zone and creates no remote authorization. The
// transfer will pin the selected output only, rather than a potentially huge
// parent containing unrelated future joins.
func (s *Store) PartitionRight(input causal.Digest, region tree.Region) (causal.Right, error) {
	var selected causal.Right
	err := s.updateCausal(func(tx *Tx, state CausalState) error {
		if coldBusy(tx) {
			return ErrNotReady // a cold plan names its exact native inputs
		}
		self := causal.Owner{VNode: s.node, Storage: storageID(tx)}
		for _, op := range state.Transfers {
			if op.Cession.Source.Owner == self && op.Phase < causal.TransferInstalled && op.Cession.Input.ID == input {
				return ErrNotReady
			}
		}
		before := state.Permissions.Sequence
		var err error
		state.Permissions, selected, err = state.Permissions.Partition(s.cluster, input, region, self)
		if err != nil {
			return err
		}
		if state.Permissions.Sequence == before {
			return nil
		}
		return writeCausal(tx, state)
	})
	return selected, err
}
