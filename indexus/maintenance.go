package indexus

import (
	"context"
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
