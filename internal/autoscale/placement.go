package autoscale

import (
	"fmt"
	"sort"
)

// Placement of a new vnode on a machine. The XOR address of the vnode is
// decided elsewhere (PreferNear); this only chooses the host that pays for
// the join. See docs/design/placement-and-resources.md.

// MachineFacts is what one machine agent reports about its host.
type MachineFacts struct {
	// Machine names the host for whoever applies the decision (agent URL).
	Machine string `json:"machine"`
	Running int    `json:"running"` // vnode processes alive
	Free    int    `json:"free"`    // slots left
	// Receiving counts the vnodes still joining: each is receiving a transfer.
	Receiving int `json:"receiving"`
	// VNodes are the names of the vnodes it hosts, to find the donor's machine.
	VNodes []string `json:"vnodes"`
	// Items is the advisory owned item count of each vnode it hosts, by name.
	// Under uniform writes a machine's write load follows the items its vnodes
	// own (AWS, 2026-11-26: write share = item share within one point).
	// Absent for a vnode that did not report: the relief rule then is off.
	Items map[string]int64 `json:"items,omitempty"`
	Cores int              `json:"cores"`
	// CPUPct is the maximum of summed vnode CPU and aggregate host CPU
	// when available, over a short window, in percent of all its cores. CPUOK false means the
	// agent could not say (an old agent): the slot-count rule then applies.
	CPUPct float64 `json:"cpu_pct"`
	CPUOK  bool    `json:"cpu_ok"`
	// HostCPU is the separately measured whole-machine scope, when available.
	HostCPUPct    float64 `json:"host_cpu_pct"`
	HostCPUOK     bool    `json:"host_cpu_ok"`
	ReceiverReady *bool   `json:"receiver_ready,omitempty"` // nil: resource admission unknown
	// Memory and disk left on the host. A reading that is not OK is not
	// checked (macOS has no /proc/meminfo).
	MemFreePct  float64 `json:"mem_free_pct"`
	MemOK       bool    `json:"mem_ok"`
	DiskFreePct float64 `json:"disk_free_pct"`
	DiskOK      bool    `json:"disk_ok"`
}

const (
	// Keep forty percent headroom for skew, joins and short bursts. These are
	// admission/scale targets, not hard instantaneous resource caps.
	defaultCPUTargetPct   = 60.0
	defaultDiskMinFreePct = 40.0
	// PlaceLocal: a free slot of the donor's own machine.
	PlaceLocal = "local"
	// PlaceExisting: a free slot of another machine that already runs vnodes.
	PlaceExisting = "existing"
	// PlaceNew: an empty machine. With no Machine, none is up: boot one and
	// let the donor ask again.
	PlaceNew = "new"
	// PlaceSlots: resource facts are missing, the machine with the most free
	// slots (the rule before resources were reported).
	PlaceSlots = "slots"
)

// Placement is where to start the vnode and the one-line reason. An empty
// Kind places nothing: there is no slot.
type Placement struct {
	Kind    string `json:"kind"`
	Machine string `json:"machine"`
	Reason  string `json:"reason"`
}

const (
	// receiverCores is the CPU budgeted on the target for one joining vnode,
	// in cores, for the whole join: applying the transfer, its writer and
	// disk time, and the writes it starts to serve. Measured once (AWS,
	// 2026-11-26, i4i.xlarge): two vnodes receiving on one 4 vCPU machine
	// used 87-89 % of it, about 1.75 cores each.
	receiverCores = 1.75

	// targetCPUMaxPct: a machine is a target only if its CPU plus the
	// receiver budget stays at or under the steady-state target. The receiver
	// budget is a measured estimate, not a bound on every future burst.
	targetCPUMaxPct = defaultCPUTargetPct

	// targetDiskMinFreePct: below this free disk a machine is no target. It
	// is the floor under which a vnode asks for a scale-up itself
	// (Config.DiskMinFreePct): a vnode placed lower would ask at once.
	targetDiskMinFreePct = defaultDiskMinFreePct

	// targetMemMinFreePct: below this free memory a machine is no target.
	// 100 minus Config.MemRefusePct: lower, the new vnode would refuse writes.
	targetMemMinFreePct = 40.0

	// maxReceiversPerMachine: joins a machine pays for at the same time. Two
	// at once is what saturated the machines of the 2026-11-26 run.
	maxReceiversPerMachine = 1
)

// Place chooses the machine of a vnode asked for by donorVNode. In order: an
// empty machine (new), then another machine with headroom that the split
// relieves (existing). The donor's own machine comes last, only when nothing
// can boot: a split on the donor's machine moves no load off it. When no
// machine qualifies it asks for a new one while canBoot. A machine cap or a
// resource shortage refuses the spawn instead of bypassing admission.
func Place(machines []MachineFacts, donorVNode string, canBoot bool) Placement {
	if len(machines) == 0 {
		return Placement{Reason: "no machine reported"}
	}
	for _, m := range machines {
		if !m.CPUOK {
			return placeBySlots(machines, "no resource facts from "+m.Machine)
		}
	}
	donor := MachineOf(machines, donorVNode)
	relieves := reliefRule(machines, donor, donorVNode)
	if m := pick(machines, func(m MachineFacts) bool { return m.Running == 0 && refusal(m) == "" }); m != nil {
		return Placement{PlaceNew, m.Machine, "empty machine: " + headroom(*m)}
	}
	if m := pick(machines, func(m MachineFacts) bool { return m.Machine != donor && refusal(m) == "" && relieves(m) }); m != nil {
		return Placement{PlaceExisting, m.Machine, "least loaded machine with headroom: " + headroom(*m)}
	}
	if canBoot {
		// A budget/quota cap never authorizes overloading a reported machine.
		// If an empty machine is already short, booting an identical one may
		// not help; report that explicitly instead of placing into it anyway.
		if pick(machines, func(m MachineFacts) bool { return m.Running == 0 && short(m) }) != nil {
			return Placement{Reason: "an empty machine is already short of disk or memory"}
		}
		return Placement{Kind: PlaceNew, Reason: "no machine with headroom that the split relieves: wait for a new machine"}
	}
	// Nothing will boot. Dividing the vnode still helps a process-bound donor,
	// so take any machine with headroom, the donor's own included.
	if m := pick(machines, func(m MachineFacts) bool { return m.Machine == donor && refusal(m) == "" }); m != nil {
		return Placement{PlaceLocal, m.Machine, "machine cap reached, donor machine keeps headroom: " + headroom(*m)}
	}
	if m := pick(machines, func(m MachineFacts) bool { return refusal(m) == "" }); m != nil {
		return Placement{PlaceExisting, m.Machine, "machine cap reached, least loaded machine with headroom: " + headroom(*m)}
	}
	return Placement{Reason: "machine cap reached: no free slot with resource headroom"}
}

// reliefRule reports whether placing the receiver on a machine moves load off
// the donor's machine. The receiver takes about half of the donor vnode's v
// items (the planner halves it): target t ends with t+v/2, the donor machine
// d with d-v/2, so the split relieves only when t+v < d. Without item counts
// for every vnode, or an unknown donor, every machine qualifies (the rule
// before items were reported).
func reliefRule(machines []MachineFacts, donor, donorVNode string) func(MachineFacts) bool {
	all := func(MachineFacts) bool { return true }
	if donor == "" {
		return all
	}
	var d, v int64
	for _, m := range machines {
		n, ok := m.load()
		if !ok {
			return all
		}
		if m.Machine == donor {
			d, v = n, m.Items[donorVNode]
		}
	}
	return func(m MachineFacts) bool {
		t, _ := m.load()
		return t+v < d
	}
}

// load is the items owned by the vnodes of the machine; ok is false when one
// of them did not report its count.
func (m MachineFacts) load() (int64, bool) {
	var n int64
	for _, name := range m.VNodes {
		items, ok := m.Items[name]
		if !ok {
			return 0, false
		}
		n += items
	}
	return n, true
}

// refusal is why a machine is not a target, or "" when it is one.
func refusal(m MachineFacts) string {
	switch {
	case m.Free <= 0:
		return "no free slot"
	case m.DiskOK && m.DiskFreePct < targetDiskMinFreePct:
		return fmt.Sprintf("disk free %.0f%% < %.0f%%", m.DiskFreePct, targetDiskMinFreePct)
	case m.MemOK && m.MemFreePct < targetMemMinFreePct:
		return fmt.Sprintf("memory free %.0f%% < %.0f%%", m.MemFreePct, targetMemMinFreePct)
	case m.Receiving >= maxReceiversPerMachine:
		return fmt.Sprintf("%d vnode still joining", m.Receiving)
	case projectedCPU(m) > targetCPUMaxPct:
		return fmt.Sprintf("cpu %.0f%% + receiver %.0f%% > %.0f%%", m.CPUPct, receiverCost(m), targetCPUMaxPct)
	}
	return ""
}

// receiverCost is receiverCores in percent of the machine. An unknown core
// count is taken as one core: such a machine is never a target by choice.
func receiverCost(m MachineFacts) float64 {
	return 100 * receiverCores / float64(max(m.Cores, 1))
}

// projectedCPU is the machine's CPU once it also pays for one more receiver.
func projectedCPU(m MachineFacts) float64 { return m.CPUPct + receiverCost(m) }

func headroom(m MachineFacts) string {
	return fmt.Sprintf("cpu %.0f%% + receiver %.0f%% <= %.0f%%", m.CPUPct, receiverCost(m), targetCPUMaxPct)
}

// pick is the least loaded machine among those ok accepts, nil if none. A
// machine short of disk or memory comes last, then the one with more joins
// in progress, then the one owning more items when both report them, then
// the higher CPU; ties go to more free slots, then to the name so that the
// choice is deterministic.
func pick(machines []MachineFacts, ok func(MachineFacts) bool) *MachineFacts {
	var kept []MachineFacts
	for _, m := range machines {
		if ok(m) {
			kept = append(kept, m)
		}
	}
	if len(kept) == 0 {
		return nil
	}
	sort.Slice(kept, func(i, j int) bool {
		a, b := kept[i], kept[j]
		switch {
		case short(a) != short(b):
			return !short(a)
		case a.Receiving != b.Receiving:
			return a.Receiving < b.Receiving
		}
		// Owned items predict where the writes go; CPU is a short window.
		if la, oka := a.load(); oka {
			if lb, okb := b.load(); okb && la != lb {
				return la < lb
			}
		}
		switch {
		case a.CPUPct != b.CPUPct:
			return a.CPUPct < b.CPUPct
		case a.Free != b.Free:
			return a.Free > b.Free
		}
		return a.Machine < b.Machine
	})
	return &kept[0]
}

// short reports a machine under its disk or memory floor.
func short(m MachineFacts) bool {
	return m.DiskOK && m.DiskFreePct < targetDiskMinFreePct || m.MemOK && m.MemFreePct < targetMemMinFreePct
}

// MachineOf is the machine hosting the vnode, "" when no agent reports it.
func MachineOf(machines []MachineFacts, vnode string) string {
	if vnode == "" {
		return ""
	}
	for _, m := range machines {
		for _, name := range m.VNodes {
			if name == vnode {
				return m.Machine
			}
		}
	}
	return ""
}

// placeBySlots is the rule used before machines reported resources: the
// machine with the most free slots, the first one on a tie.
func placeBySlots(machines []MachineFacts, why string) Placement {
	best := -1
	for i, m := range machines {
		if m.Free > 0 && (best < 0 || m.Free > machines[best].Free) {
			best = i
		}
	}
	if best < 0 {
		return Placement{Reason: why + ": no free slot"}
	}
	return Placement{PlaceSlots, machines[best].Machine, why + ": most free slots"}
}
