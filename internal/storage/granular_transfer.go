package storage

import (
	"context"
	"errors"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// BeginCausal records the intent before discovery, so concurrent new zones join
// its MigrationSet. Discovery reads keys only, in pages; no regional payload is
// materialised or hashed. Existing frozen rows and proofs survive every retry.
func (s *Store) BeginCausal(ctx context.Context, operation string, token causal.Token, target causal.Holder, region causal.Region) (CausalTransfer, error) {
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
		result = CausalTransfer{Granular: true, Certificate: causal.Certificate{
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
	if result.Frozen || result.Installed {
		return result, nil
	}
	var from *protocol.ZoneKey
	for {
		var page []protocol.ZoneKey
		done := false
		err = s.view(func(tx *Tx) error {
			err := s.eachInventoryZoneFrom(ctx, tx, nil, from, 0, region.Contains, rowsNone, func(z protocol.ZoneKey, _ []*row) error {
				if from != nil && z == *from {
					return nil
				}
				if len(page) == 512 {
					return errInventoryPage
				}
				page = append(page, z)
				return nil
			})
			if errors.Is(err, errInventoryPage) {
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
			return result, nil
		}
	}
}

// fenceGranularRegion closes discovery only once every known zone installed.
// The check shares the writer transaction with noteMigrationZone: a new zone
// either joins the next warm pass or is refused by the committed fence.
func (s *Store) fenceGranularRegion(operation string) (CausalTransfer, error) {
	var out CausalTransfer
	err := s.updateCausal(func(tx *Tx, state CausalState) error {
		var err error
		out, err = s.outgoingTransfer(state, operation)
		if err != nil || out.Frozen {
			return err
		}
		ready := true
		if err := eachZoneState(tx, state, operation, func(st ZoneState) bool {
			ready = st.Transferred && st.Acked
			return ready
		}); err != nil {
			return err
		}
		if !ready {
			return ErrNotReady
		}
		out.Frozen = true
		state.Transfers[operation] = out
		return writeCausal(tx, state)
	})
	return out, err
}

// SealCausalRegion consolidates immutable per-zone proofs after the last flip.
// The region certificate commits to those seals, including the original bytes
// of zones the receiver has since updated. It never rereads their payloads.
func (s *Store) SealCausalRegion(operation string) (CausalTransfer, error) {
	var out CausalTransfer
	seals := make([]zoneSeal, 0)
	var barrier uint64
	err := s.view(func(tx *Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		out, err = s.outgoingTransfer(state, operation)
		if err != nil || !out.Granular || out.Emitted {
			return err
		}
		if !out.Frozen {
			return ErrNotReady
		}
		var failed error
		err = eachZoneState(tx, state, operation, func(st ZoneState) bool {
			if !st.Transferred || !st.Acked {
				failed = ErrNotReady
				return false
			}
			zt, ok, err := zoneTransferOf(tx, state, operation, st.Zone)
			if err != nil || !ok {
				failed = errors.Join(err, ErrNotReady)
				return false
			}
			seals = append(seals, zoneSeal{Zone: st.Zone, Digest: zt.DataDigest})
			barrier = max(barrier, zt.Seq)
			return true
		})
		return errors.Join(err, failed)
	})
	if err != nil || !out.Granular || out.Emitted {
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
		current.Certificate.DataDigest, current.Certificate.Barrier = digest, barrier
		state.Transfers[operation] = current
		out = current
		return writeCausal(tx, state)
	})
	return out, err
}
