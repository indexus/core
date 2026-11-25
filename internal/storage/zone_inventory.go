package storage

import (
	"context"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// ZoneInventory is an immutable snapshot of canonical zone identities, including
// tombstone-only zones. It is a conservative inventory, not authority or sums.
// It pins no database view and owns no second copy of records or index nodes.
type ZoneInventory struct {
	root     *spatialNode
	revision uint64
}

// ZoneInventory reuses the catalog used by spatial reads and transfers. Cold
// construction reads record headers once; hot capture takes only the index lock.
func (s *Store) ZoneInventory(ctx context.Context) (ZoneInventory, error) {
	for {
		if err := s.ensureSpatial(ctx); err != nil {
			return ZoneInventory{}, err
		}
		s.spatial.mu.Lock()
		state := s.spatial.state.Load()
		revision := s.spatial.revision
		s.spatial.mu.Unlock()
		if state != nil {
			return ZoneInventory{state.root, revision}, nil
		}
	}
}

// Revision changes on zone creation, removal or catalog replacement, not on
// unrelated control commits. It is process-local: consumers discard it on reopen.
func (v ZoneInventory) Revision() uint64 { return v.revision }

// Each visits zone identities without reading values or calculating aggregates.
func (v ZoneInventory) Each(ctx context.Context, visit func(tree.ZoneKey) bool) error {
	stopped := false
	var walk func(*spatialNode)
	walk = func(n *spatialNode) {
		if n == nil || stopped || ctx.Err() != nil {
			return
		}
		walk(n.left)
		if stopped || ctx.Err() != nil {
			return
		}
		stopped = !visit(n.zone)
		if !stopped {
			walk(n.right)
		}
	}
	walk(v.root)
	return ctx.Err()
}
