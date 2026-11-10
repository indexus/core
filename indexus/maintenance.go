package indexus

import (
	"context"
	"strings"
)

func (n *Node) Refresh() error { return n.RefreshContext(context.Background()) }

func (n *Node) RefreshContext(ctx context.Context) error {
	if n.mesh == nil {
		return ErrNotReady
	}
	return n.meshMaintainContext(ctx)
}

func (n *Node) zoneWriteHeat(key Key) int64 {
	if n == nil {
		return 0
	}
	n.heatMu.Lock()
	defer n.heatMu.Unlock()
	return n.zoneHeat[key]
}

// Update explicitly reconciles remote boundaries. Periodic workers use
// UpdateContext and its bounded reconciliation cadence.
func (n *Node) Update() error {
	if n.mesh == nil {
		return ErrNotReady
	}
	return n.meshReconcileSummariesContext(context.Background(), true)
}

func (n *Node) UpdateContext(ctx context.Context) error {
	if n.mesh == nil {
		return ErrNotReady
	}
	return n.meshUpdateSummariesContext(ctx)
}

func (n *Node) Children(collection, parent string) (map[string]*ChildEntry, error) {
	if n.mesh == nil {
		return nil, ErrNotReady
	}
	_, set, err := n.durableGet(collection, parent)
	if err != nil {
		return nil, err
	}
	out := make(map[string]*ChildEntry)
	for key, ab := range set.List() {
		if !strings.ContainsRune(key, ':') && IsDirectChild(BASE64, parent, key) {
			out[key] = &ChildEntry{Abelian: ab.Clone()}
		}
	}
	return out, nil
}
