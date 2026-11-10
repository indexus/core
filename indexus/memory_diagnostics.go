package indexus

// SummaryCacheSizes describes derived, rebuildable state, never user data or
// authority. It uses constant-time counters so diagnostics do not scan the tree.
type SummaryCacheSizes struct {
	Zones         int  `json:"zones"`
	DirectZones   int  `json:"direct_zones"`
	BoundaryKeys  int  `json:"boundary_keys"`
	PendingWrites int  `json:"pending_writes"`
	Ready         bool `json:"ready"`
}

func (n *Node) SummaryCacheSizes() SummaryCacheSizes {
	if n.mesh == nil {
		return SummaryCacheSizes{}
	}
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	if n.mesh.summaries == nil {
		return SummaryCacheSizes{}
	}
	return SummaryCacheSizes{Zones: n.mesh.summaries.nodes, DirectZones: n.mesh.summaries.sources, BoundaryKeys: len(n.mesh.summaries.boundaries), PendingWrites: len(n.mesh.building), Ready: !n.mesh.lastFold.IsZero()}
}
