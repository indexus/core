package indexus

import (
	"fmt"
	"log/slog"

	"github.com/indexus/go-indexus-core/internal/tree"
)

// planningState is one local advisory sample. It is reused for choice and
// validation; only a later durable intent/grant can authorize execution.
func (n *Node) planningState(reason string) (MachineState, error) {
	if n == nil || n.durableStore() == nil {
		return MachineState{}, ErrNotReady
	}
	routing, err := n.durableStore().CausalRouting()
	if err != nil {
		return MachineState{}, err
	}
	capacity, usage, err := n.durableStore().CapacityUsage()
	if err != nil {
		return MachineState{}, err
	}
	zones, err := n.zoneStats()
	if err != nil {
		return MachineState{}, err
	}
	st := MachineState{MachineID: MachineID(n.Name()), Capacity: capacity, Usage: usage, View: routing.Current(), Donor: FromSlice(n.ID()), Zones: zones}
	st.Pressure.Disk = float64(usage.PhysicalLoad())
	if n.machine != nil {
		st.WriteCap = n.machine.WriteCap
		st.WriteLoad = n.machine.WriteLoad
	}
	if st.WriteCap > 0 {
		for _, z := range zones {
			st.Pressure.Writes += z.WriteFast
		}
	}
	if n.autoscale != nil {
		st.ItemLimit = int64(n.autoscale.Config().ItemsLimit)
	}
	// Process resource pressure is an explicit request to divide owned load. It
	// is not a fabricated byte count or an exception to the geometric planner.
	st.Rebalance = reason != "" && reason != "items"
	return st, nil
}

func (n *Node) zoneStats() ([]ZoneStats, error) {
	if n == nil || n.durableStore() == nil {
		return nil, ErrNotReady
	}
	stats, err := n.durableStore().PlanningStats()
	if err != nil {
		return nil, err
	}
	out := make([]ZoneStats, 0, len(stats))
	for _, z := range stats {
		if z.Bytes <= 0 || z.Items < 0 {
			return nil, fmt.Errorf("invalid planning counters for %s/%s", z.Zone.Collection, z.Zone.Location)
		}
		out = append(out, ZoneStats{Zone: z.Zone, Items: z.Items, Bytes: z.Bytes, WriteFast: float64(n.zoneWriteHeat(Key{Collection: z.Zone.Collection, Location: z.Zone.Location}))})
	}
	return out, nil
}

func (n *Node) evaluateScaleDecision() Decision {
	st, err := n.planningState("")
	if err != nil {
		return Decision{Err: err}
	}
	return EvaluateMachine(st)
}

func (n *Node) preferNearsForLoadSplit(spawnN int, fallback string) []string {
	return n.preferNearsForDemand("", spawnN, fallback)
}
func (n *Node) preferNearsForDemand(reason string, spawnN int, _ string) []string {
	if n == nil || n.mesh == nil {
		return nil
	}
	names, err := n.mesh.service.PendingSpawnNames()
	if err != nil {
		return nil
	}
	if len(names) > 0 {
		return names
	}
	st, err := n.planningState(reason)
	if err != nil {
		slog.Warn("cannot sample scale state", "err", err)
		return nil
	}
	d := EvaluateMachine(st)
	if d.Kind != KindHotSplit && d.Kind != KindRegionalAdd {
		return nil
	}
	return n.namesFromScaleState(d, spawnN, st)
}

func (n *Node) namesFromScalePlan(d Decision, spawnN int) []string {
	st, err := n.planningState("")
	if err != nil {
		return nil
	}
	return n.namesFromScaleState(d, spawnN, st)
}
func (n *Node) namesFromScaleState(d Decision, spawnN int, st MachineState) []string {
	if spawnN < 1 {
		return nil
	}
	// Validation uses the same detached view/statistics as the decision, while
	// this fresh digest rejects intervening membership before durable reservation.
	current, err := n.durableStore().CausalRouting()
	if err != nil || current.Current().Digest != st.View.Digest {
		return nil
	}
	vp, err := ValidatePlan(st.View, d.Plan, st.Zones)
	if err != nil {
		slog.Warn("scale plan failed XOR validation", "err", err, "reason", d.Plan.Reason)
		return nil
	}
	keys := make([]tree.ZoneKey, 0, len(vp.Changes))
	for _, ch := range vp.Changes {
		keys = append(keys, ch.Zone)
	}
	if len(keys) == 0 {
		keys = zoneKeysFromStats(st.Zones)
	}
	comps, err := BuildActivationComponents(vp.Current, vp.Next, keys)
	if err != nil {
		slog.Warn("activation components", "err", err)
		return nil
	}
	// A validated plan is one decision: truncating it would change its geometry.
	tags := SpawnTags(vp, comps, len(vp.Plan.Add))
	if len(tags) > 0 {
		if err := n.reserveScalePlan(vp.Plan); err != nil {
			slog.Warn("scale plan not durably reserved", "err", err)
			return nil
		}
	}
	return tags
}

// StorageUsage reports capacity and owned bytes for GET /metrics.
func (n *Node) StorageUsage() (capacity, owned int64, err error) {
	if n == nil || n.durableStore() == nil {
		return 0, 0, ErrNotReady
	}
	// Monitoring only: the last usage read when the store is busy.
	capacity, usage := n.durableStore().MonitoredUsage()
	return capacity, usage.Owned, nil
}

// CommitStats is the store's group commit for GET /metrics: transactions,
// writes they carried, and power-of-two microsecond buckets of a commit and of
// one write's wait for it.
func (n *Node) CommitStats() map[string]any {
	if n == nil || n.durableStore() == nil {
		return nil
	}
	c := n.durableStore().CommitStats()
	return map[string]any{"commits": c.Commits, "writes": c.Writes, "commit_us_log2": c.CommitLog2, "wait_us_log2": c.WaitLog2, "stages": c.Stages, "admission_refused": c.Refused, "pending": c.Pending, "pending_bytes": c.PendingBytes, "peak_pending": c.PeakPending}
}

func SpawnTags(vp *ValidatedPlan, comps []*ActivationComponent, spawnN int) []string {
	if spawnN < 1 {
		spawnN = 1
	}
	var names []string
	seen := map[string]bool{}
	add := func(name string) {
		if name == "" || seen[name] {
			return
		}
		seen[name] = true
		names = append(names, name)
	}
	for _, c := range comps {
		for _, d := range c.Delta.Add {
			add(d.Name)
			if len(names) >= spawnN {
				return names
			}
		}
	}
	if vp != nil {
		for _, d := range vp.Plan.Add {
			add(d.Name)
			if len(names) >= spawnN {
				return names
			}
		}
	}
	return names
}

func zoneKeysFromStats(zones []ZoneStats) []tree.ZoneKey {
	out := make([]tree.ZoneKey, 0, len(zones))
	for _, z := range zones {
		out = append(out, z.Zone)
	}
	return out
}
