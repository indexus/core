package storage

import (
	"context"
	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// CausalInventoryPrefix has the same completeness contract as CausalInventory,
// but excludes unrelated canonical zone keys before decoding their records.
// The geometric ID is insufficient here: ancestors and descendants may share it.
func (s *Store) CausalInventoryPrefix(collection, prefix string) ([]Snapshot, error) {
	zone, err := protocol.NewZoneKey(collection, prefix)
	if err != nil {
		return nil, err
	}
	return s.causalInventory(&zone)
}

func (s *Store) causalInventory(query *protocol.ZoneKey) ([]Snapshot, error) {
	return read(s, func(tx *Tx) ([]Snapshot, error) {
		if _, err := s.completeInventorySnapshot(context.Background(), tx); err != nil {
			return nil, err
		}
		return s.inventoryScan(context.Background(), tx, false, query, 0, nil)
	})
}

// completeInventorySnapshot preserves the global completeness guards, including empty shards.
func (s *Store) completeInventorySnapshot(ctx context.Context, tx *Tx) (*causalSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cached, err := s.causalSnapshot(tx)
	if err != nil {
		return nil, err
	}
	for _, transfer := range cached.state.Transfers {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if transfer.Installed || transfer.Certificate.From.Storage != cached.storageID {
			continue
		}
		// A point flip preceding installation is not evidence of an empty
		// shard. Keep the whole-inventory guard even for an empty prefix.
		if transfer.Frozen {
			return nil, ErrFrozen
		}
		for _, zone := range transfer.Zones {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if zone.Frozen {
				return nil, ErrFrozen
			}
		}
	}
	leaves, err := cached.replica.Leaves(causal.Region{})
	if err != nil {
		return nil, err
	}
	for _, token := range leaves {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		grant, err := cached.replica.Grant(token)
		if err != nil {
			return nil, err
		}
		if grant.Holder.VNode != s.node || grant.Holder.Storage != cached.storageID {
			continue
		}
		// Empty, uninstalled regions still make a complete read unavailable.
		if err := cached.placed(); err != nil {
			return nil, err
		}
		if !installedToken(cached.state, token) {
			return nil, ErrNotReady
		}
	}
	return cached, nil
}
