package storage

import (
	"bytes"
	"context"
	"errors"
	"slices"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// CompactAuthority checkpoints validated authority off writeMu. It is admitted
// only outside local transfers; a concurrent fence/reservation cancels commit.
// Installation state and anti-replay context survive, historical payloads do not.
func (s *Store) CompactAuthority(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var before *causalSnapshot
	if err := s.view(func(tx *Tx) error {
		var err error
		before, err = s.causalSnapshot(tx)
		if err != nil {
			return err
		}
		for _, tr := range before.state.Transfers {
			if !tr.Installed {
				return ErrNotReady
			}
		}
		if before.state.Moving != nil || coldBusy(tx) {
			return ErrNotReady
		}
		return nil
	}); err != nil {
		return err
	}
	replica := before.replica.Clone()
	sequence := before.state.AuthorityCounter
	installed := slices.Clone(before.state.Installed)
	if before.selfPlacement.Valid() && before.selfPlacement.Storage == before.storageID {
		var err error
		installed, err = replica.CoalesceInstalled(before.selfPlacement, installed, &sequence)
		if err != nil {
			return err
		}
	}

	if err := replica.Compact(); err != nil {
		return err
	}
	next := replica.DeltaSince(nil)
	if err := ctx.Err(); err != nil {
		return err
	}
	live, err := replica.Leaves(tree.Region{})
	if err != nil {
		return err
	}
	keep := make(map[causal.Token]bool, len(live))
	for _, token := range live {
		keep[token] = true
	}
	err = s.update(func(tx *Tx) error {
		current, err := s.causalSnapshot(tx)
		if err != nil {
			return err
		}
		state := current.state.cloneControl()
		if err := ctx.Err(); err != nil {
			return err
		}

		if current.inputDigest != before.inputDigest || !bytes.Equal(current.version, before.version) || state.AuthorityCounter != before.state.AuthorityCounter {
			return errCausalStale
		}
		for _, tr := range state.Transfers {
			if !tr.Installed {
				return ErrNotReady
			}
		}
		if state.Moving != nil || coldBusy(tx) {
			return ErrNotReady
		}
		state.Delta = next
		state.AuthorityCounter = sequence
		state.Installed = slices.DeleteFunc(slices.Clone(installed), func(token causal.Token) bool { return !keep[token] })
		// Completed receipts are forgotten only after their bounded row collectors
		// finished. Old install messages are guarded by the current frontier below.
		for op, tr := range state.Transfers {
			if tr.Installed && !tr.ZonesFrozen && !tx.any(zoneStatesRows(op)) && !tx.any(transferRows(op)) && !tx.any(stagingRows(op)) {
				delete(state.Transfers, op)
			}
		}
		if causal.Hash(state.Delta) == current.inputDigest && len(state.Installed) == len(current.state.Installed) && len(state.Transfers) == len(current.state.Transfers) {
			return errKnowledgeAlreadyMerged
		}
		return writeCausal(tx, state)
	})
	if errors.Is(err, errKnowledgeAlreadyMerged) {
		return nil
	}
	if errors.Is(err, errCausalStale) {
		return ErrReadChanged
	}
	return err
}

// transferReplay distinguishes a completed/revoked operation from a prepared
// install. The disk's installed set remains separate from checkpoint knowledge.
func (s *Store) transferReplay(tx *Tx, c causal.Certificate) (done bool, err error) {
	if len(c.Outputs) == 0 {
		return false, ErrConflict
	}
	if tx == nil {
		err = s.view(func(tx *Tx) error { var e error; done, e = s.transferReplay(tx, c); return e })
		return done, err
	}
	cached, err := s.causalSnapshot(tx)
	if err != nil {
		return false, err
	}
	child := causal.Token{Certificate: c.Digest(), Index: 0}
	live, observed := cached.replica.AuthorityStatus(child, c.Op)
	if live && installedToken(cached.state, child) {
		return true, nil
	}
	if cached.state.Delta.Checkpoint != nil && observed && !live {
		if c.Cluster != s.cluster || c.Op.Actor != c.From.Storage || !s.localHolder(tx, c.Outputs[0].Holder) {
			return false, ErrConflict
		}
		// A retired child stays retired. Acknowledge the obsolete operation
		// without mounting bytes or installing any right. Under the honest-peer
		// checkpoint contract, consuming this disk's child required acquiring it
		// first. Requiring that child to remain live forever stranded its source
		// after a lost ACK followed by local coalescing/receipt compaction.
		return true, nil
	}
	return false, nil
}
