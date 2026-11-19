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

// completeInventorySnapshot is the snapshot a read serves. Reads are never
// refused for a transfer in progress: a frozen zone is still on its source,
// as of its freeze, and a region not installed yet is read as this disk
// holds it. Reads may be stale or partial for a while; the system converges,
// as aggregates do. Only placement errors stay: they route the read to the
// vnode that holds the zone.
func (s *Store) completeInventorySnapshot(ctx context.Context, tx *Tx) (*causalSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cached, err := s.causalSnapshot(tx)
	if err != nil {
		return nil, err
	}
	leaves, err := cached.replica.Leaves(causal.Region{})
	if err != nil {
		return nil, err
	}
	for _, token := range leaves {
		grant, err := cached.replica.Grant(token)
		if err != nil {
			return nil, err
		}
		if grant.Holder.VNode != s.node || grant.Holder.Storage != cached.storageID {
			continue
		}
		if err := cached.placed(); err != nil {
			return nil, err
		}
		// The rows of a region not installed yet are still on its source: the
		// mesh forwards the read there (IncomingSource).
		if !installedToken(cached.state, token) {
			return nil, ErrNotReady
		}
	}
	return cached, nil
}

// IncomingSource is the sender of a transfer to this disk not installed yet:
// the disk that still holds, and serves, its rows.
func (s *Store) IncomingSource() (causal.Holder, bool, error) {
	return read2(s, func(tx *Tx) (causal.Holder, bool, error) {
		cached, err := s.causalSnapshot(tx)
		if err != nil {
			return causal.Holder{}, false, err
		}
		for _, t := range cached.state.Transfers {
			if !t.Installed && len(t.Certificate.Outputs) > 0 && t.Certificate.Outputs[0].Holder.Storage == cached.storageID {
				return t.Certificate.From, true, nil
			}
		}
		return causal.Holder{}, false, nil
	})
}

func read2[A, B any](s *Store, fn func(*Tx) (A, B, error)) (A, B, error) {
	var a A
	var b B
	_, err := read(s, func(tx *Tx) (struct{}, error) {
		var err error
		a, b, err = fn(tx)
		return struct{}{}, err
	})
	return a, b, err
}
