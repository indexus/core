package storage

import (
	"context"
	"errors"
	"github.com/indexus/go-indexus-core/internal/tree"

	"github.com/indexus/go-indexus-core/internal/causal"
)

// BeginCausal records the intent before discovery, so concurrent new zones join
// its MigrationSet. Discovery reads keys only, in pages; no regional payload is
// materialised or hashed. Existing frozen rows and proofs survive every retry.
func (s *Store) BeginCausal(ctx context.Context, operation string, token causal.Token, target causal.Holder, region tree.Region) (CausalTransfer, error) {
	var result CausalTransfer
	err := s.updateCausal(func(tx *Tx, state CausalState) error {
		if old, ok := state.Transfers[operation]; ok {
			if old.Certificate.Previous != token || len(old.Certificate.Outputs) == 0 || old.Certificate.Outputs[0] != (causal.Grant{Region: region, Holder: target}) {
				return ErrConflict
			}
			result = old
			return nil
		}
		grant, outputs, err := s.transferOutputs(tx, state, operation, token, target, region)
		if err != nil {
			return err
		}
		state.AuthorityCounter++
		result = CausalTransfer{Granular: true, Certificate: causal.Certificate{
			Op:      causal.Dot{Actor: storageID(tx), Sequence: state.AuthorityCounter},
			Cluster: s.cluster, Operation: operation, Previous: token, From: grant.Holder,
			Outputs: outputs, DataDigest: causal.Hash([]Snapshot(nil)),
		}}
		state.Transfers[operation] = result
		return s.writeCausalChecked(tx, state)
	})
	if err != nil {
		return result, err
	}
	if !result.Granular {
		return s.CaptureCausal(operation, token, target, region)
	}
	if result.Frozen || result.Installed || result.Discovered {
		return result, nil
	}
	var from *tree.ZoneKey
	for {
		var page []tree.ZoneKey
		done := false
		err = s.view(func(tx *Tx) error {
			err := s.eachInventoryZoneFrom(ctx, tx, nil, from, 0, region.Contains, rowsNone, func(z tree.ZoneKey, _ []*row) error {
				if from != nil && z == *from {
					return nil
				}
				if len(page) == 512 {
					return errZonePageFull
				}
				page = append(page, z)
				return nil
			})
			if errors.Is(err, errZonePageFull) {
				return nil
			}
			done = err == nil
			return err
		})
		if err != nil {
			return result, err
		}
		if len(page) > 0 {
			err = s.updateCausal(func(tx *Tx, state CausalState) error {
				for _, z := range page {
					if _, exists, err := zoneStateOf(tx, state, operation, z); err != nil {
						return err
					} else if !exists {
						if err := putZoneState(tx, operation, ZoneState{Zone: z}); err != nil {
							return err
						}
					}
				}
				return nil
			})
			if err != nil {
				return result, err
			}
			z := page[len(page)-1]
			from = &z
		}
		if done {
			err = s.updateCausal(func(tx *Tx, state CausalState) error {
				tr := state.Transfers[operation]
				tr.Discovered = true
				state.Transfers[operation] = tr
				return writeCausal(tx, state)
			})
			result.Discovered = err == nil
			return result, err
		}
	}
}

// fenceGranularRegion closes discovery once every known zone has installed and
// been ACKed, unless force is true (bounded fallback under unbounded new-zone
// creation). Readiness is scanned in bounded read pages and validated in O(1)
// against zoneStatesVersion inside the writer transaction.
func (s *Store) fenceGranularRegion(operation string, force bool) (CausalTransfer, error) {
	var out CausalTransfer
	if err := s.view(func(tx *Tx) error {
		cached, err := s.causalSnapshot(tx)
		if err != nil {
			return err
		}
		out, err = s.outgoingTransfer(cached.state, operation)
		return err
	}); err != nil || out.Frozen {
		return out, err
	}
	var ver uint64
	if !force {
		ready := true
		var err error
		ver, err = s.eachZoneStatePaged(operation, func(_ *Tx, _ CausalState, st ZoneState) (bool, error) {
			ready = st.Transferred && st.Acked
			return ready, nil
		})
		if errors.Is(err, errZoneStatesChanged) || !ready {
			return out, ErrNotReady
		}
		if err != nil {
			return out, err
		}
	}
	err := s.updateCausal(func(tx *Tx, state CausalState) error {
		var err error
		out, err = s.outgoingTransfer(state, operation)
		if err != nil || out.Frozen {
			return err
		}
		if !force && zoneStatesVersion(tx, operation) != ver {
			return ErrNotReady
		}
		out.Frozen = true
		state.Transfers[operation] = out
		return writeCausal(tx, state)
	})
	return out, err
}

// ForceFreezeRegion fences a granular region even if late-born zones remain,
// so unbounded zone creation cannot starve regional closure indefinitely.
func (s *Store) ForceFreezeRegion(operation string) (CausalTransfer, error) {
	state, err := s.CausalState()
	if err != nil {
		return CausalTransfer{}, err
	}
	if state.Transfers[operation].Granular {
		return s.fenceGranularRegion(operation, true)
	}
	return s.FreezeRegion(operation)
}

// SealCausalRegion consolidates immutable per-zone proofs after the last flip.
// Proofs are scanned in bounded read pages and hashed outside any store lock,
// then committed after an O(1) version check. It never rereads zone payloads.
func (s *Store) SealCausalRegion(operation string) (CausalTransfer, error) {
	var out CausalTransfer
	for range 4 {
		if err := s.view(func(tx *Tx) error {
			cached, err := s.causalSnapshot(tx)
			if err != nil {
				return err
			}
			out, err = s.outgoingTransfer(cached.state, operation)
			if err != nil || !out.Granular || out.Emitted {
				return err
			}
			if !out.Frozen {
				return ErrNotReady
			}
			return nil
		}); err != nil || !out.Granular || out.Emitted {
			return out, err
		}
		seals := make([]zoneSeal, 0)
		var barrier uint64
		ver, err := s.eachZoneStatePaged(operation, func(tx *Tx, state CausalState, st ZoneState) (bool, error) {
			if !st.Transferred || !st.Acked {
				return false, ErrNotReady
			}
			zt, ok, err := zoneTransferOf(tx, state, operation, st.Zone)
			if err != nil || !ok {
				return false, errors.Join(err, ErrNotReady)
			}
			seals = append(seals, zoneSeal{Zone: st.Zone, Digest: zt.DataDigest})
			barrier = max(barrier, zt.Seq)
			return true, nil
		})
		if errors.Is(err, errZoneStatesChanged) {
			continue
		}
		if err != nil {
			return out, err
		}
		digest := regionDigest(seals)
		err = s.updateCausal(func(tx *Tx, state CausalState) error {
			current, err := s.outgoingTransfer(state, operation)
			if err != nil {
				return err
			}
			if current.Emitted {
				out = current
				return nil
			}
			if !current.Frozen {
				return ErrNotReady
			}
			if zoneStatesVersion(tx, operation) != ver {
				return errZoneStatesChanged
			}
			current.Certificate.DataDigest, current.Certificate.Barrier = digest, barrier
			state.Transfers[operation] = current
			out = current
			return writeCausal(tx, state)
		})
		if errors.Is(err, errZoneStatesChanged) {
			continue
		}
		return out, err
	}
	return out, ErrNotReady
}
