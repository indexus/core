package indexus

import (
	"time"
)

func (n *Node) Routing() ([]Contact, error) {
	return n.traverseRouting(true), nil
}

func (n *Node) Acknowledged() ([]Contact, error) {
	return n.traverseAcknowledged(true), nil
}

func (n *Node) Registered() ([]Contact, error) {
	return n.traverseRegistered(true), nil
}

func (n *Node) Ownership() (map[string]map[string]map[string]any, error) {
	if n.mesh == nil {
		return nil, ErrNotReady
	}
	inventory, err := n.durableStore().PlanningStats()
	if err != nil {
		return nil, err
	}
	out := map[string]map[string]map[string]any{}
	for _, snap := range inventory {
		if out[snap.Zone.Collection] == nil {
			out[snap.Zone.Collection] = map[string]map[string]any{}
		}
		out[snap.Zone.Collection][snap.Zone.Location] = map[string]any{}
	}
	return out, nil
}

func (n *Node) OwnershipStats() (collections, zones int) {
	if n.mesh == nil {
		return 0, 0
	}
	stats, err := n.durableStore().PlanningStats()
	if err != nil {
		return 0, 0
	}
	seen := make(map[string]struct{})
	for _, z := range stats {
		seen[z.Zone.Collection] = struct{}{}
	}
	return len(seen), len(stats)
}

// measuredOwnership is advisory, published by the same scan that measures items.
type measuredOwnership struct{ collections, zones int }

// MeasuredOwnershipStats never opens a disk transaction. Monitoring may be
// briefly stale; ownership decisions continue to use durable authority.
func (n *Node) MeasuredOwnershipStats() (collections, zones int) {
	if stats := n.measuredOwnership.Load(); stats != nil {
		return stats.collections, stats.zones
	}
	return 0, 0
}

func (n *Node) Count() (int, error) {
	if n.mesh == nil {
		return 0, ErrNotReady
	}
	inventory, err := n.mesh.service.Store.PlanningStats()
	if err != nil {
		return 0, err
	}
	total := 0
	collections := make(map[string]struct{})
	for _, snap := range inventory {
		total += int(snap.Items)
		collections[snap.Zone.Collection] = struct{}{}
	}
	n.measuredOwnership.Store(&measuredOwnership{collections: len(collections), zones: len(inventory)})
	n.items.Store(int64(total))
	return total, nil
}

func (n *Node) Items() int {
	return int(n.items.Load())
}

func (n *Node) MeasureItems() {
	if _, err := n.Count(); err != nil {
		return
	}
	n.lastCountAt.Store(time.Now().UnixNano())
}
