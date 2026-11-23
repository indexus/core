package indexus

import (
	"log/slog"
	"time"

	"github.com/indexus/go-indexus-core/internal/autoscale"
)

// Process spawn remains the machine provisioner. PreferNear tags come only
// from a validated HotTrie or Regional ADD plan. No plan means no spawn.

// EnableAutoscale wires the process-spawn controller. Placement tags are
// taken from a validated topology plan when HotTrie/Regional ADD applies.
func (n *Node) EnableAutoscale(cfg autoscale.Config) {
	n.autoscale = autoscale.New(cfg)
	n.autoscale.SetNearBuilder(n.preferNearsForDemand)
}

func (n *Node) AutoscaleSnapshot() map[string]any {
	if n.autoscale == nil {
		return map[string]any{"enabled": false}
	}
	return n.autoscale.Snapshot()
}

// retainedOwnedMetrics reports the current stable ownership snapshot. Handoff
// rounds are synchronous under transferMu, so there is no pending-outbound set.
func (n *Node) retainedOwnedMetrics() (zones, items int) {
	_, zones = n.OwnershipStats()
	return zones, n.Items()
}

// writeDemandRate is the vnode's write demand per second since the previous
// call (autoscale ticks only).
func (n *Node) writeDemandRate(now time.Time) float64 {
	if n.mesh == nil {
		return 0
	}
	m := n.mesh
	count := m.service.Demand.Load()
	rate := 0.0
	if elapsed := now.Sub(m.demandAt).Seconds(); !m.demandAt.IsZero() && elapsed > 0 {
		rate = float64(count-m.demandSeen) / elapsed
	}
	m.demandAt, m.demandSeen = now, count
	return rate
}

// openTransferMaxHold caps how long an open transfer can pause autoscale
// before logging a warning and letting autoscale resume.
const openTransferMaxHold = 3 * time.Minute

func (n *Node) hasOpenTransfer() bool {
	if n == nil || n.durableStore() == nil {
		return false
	}
	open := false
	if _, incoming, err := n.durableStore().IncomingSource(); err == nil && incoming {
		open = true
	} else if snap, err := n.durableStore().CausalRouting(); err == nil && snap.HasOpenTransfer() {
		open = true
	}
	if !open {
		n.openTransferSince.Store(0)
		return false
	}
	now := time.Now().UnixNano()
	since := n.openTransferSince.Load()
	if since == 0 {
		n.openTransferSince.Store(now)
		return true
	}
	if held := time.Duration(now - since); held >= openTransferMaxHold {
		slog.Warn("open transfer exceeded autoscale hold; resuming autoscale", "held", held.Round(time.Second))
		return false
	}
	return true
}

func (n *Node) AutoscaleTick() {
	if n.autoscale == nil || n.hasOpenTransfer() {
		return
	}
	cfg := n.autoscale.Config()
	diskPath := cfg.StoragePath
	if diskPath == "" {
		diskPath = "."
	}
	zones, items := n.retainedOwnedMetrics()
	in := autoscale.Input{
		Queue:      0,
		OwnedZones: zones,
		OwnedItems: items,
		WriteRate:  n.writeDemandRate(time.Now()),
		Resources:  autoscale.SampleResources(diskPath),
		SelfName:   n.Name(),
	}
	if view := n.topologyView(); view != nil {
		for _, v := range view.Active {
			in.ActiveIDs = append(in.ActiveIDs, v.ID)
		}
	}
	n.autoscale.Tick(in,
		func(req autoscale.Request) error {
			inserts := n.autoscale.Inserts()
			spawnN := req.SpawnCount
			if spawnN < 1 {
				spawnN = 1
			}
			slog.Info("under pressure, asking for peers",
				"reason", req.Reason,
				"spawn_count", spawnN,
				"prefer_near", req.PreferNear,
				"prefer_nears", req.PreferNears,
				"queue", in.Queue,
				"inserts_window", inserts,
				"owned_items_retained", in.OwnedItems,
				"cpu_pct", in.Resources.CPUPct,
				"mem_pct", in.Resources.MemPct,
				"disk_free_pct", in.Resources.DiskFreePct,
			)
			return n.autoscale.PostScale(
				cfg.ProvisionerURL, n.Name(), inserts, zones,
				req.PreferNear, req.Reason, spawnN, req.PreferNears,
			)
		},
	)
}
