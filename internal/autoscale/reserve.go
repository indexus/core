package autoscale

import (
	"math"
	"time"
)

// Below this fraction a fleet already has ample idle CPU. Individual joins
// still need an admissible remote host, including space for the copy.
const reuseCPUPercent = 30.0

// BootLead is how long a machine asked for now takes to carry load: its boot
// and its first join. AWS, 2026-11-30: a machine answered 22 s after its
// request, and a join by units takes a few seconds more.
const BootLead = 30 * time.Second

// LoadSpan is how long a load must have been seen to count: the CPU window
// of a machine agent. A burst of one survey starts no machine.
const LoadSpan = 10 * time.Second

// ReceiverOffer is one immediately admissible incoming join, not a slot count.
func ReceiverOffer(m MachineFacts) (ready, known bool) {
	if !m.CPUOK || m.Cores <= 0 || !m.MemOK || !m.DiskOK || (m.ResourceManaged || m.AddressSlots > 0) && !m.HostCPUOK {
		return false, false
	}
	return ReceiverRefusal(m) == "", true
}

// Reserve is how many machines the fleet is short of (BOOT-1). The count
// follows the CPU the machines use, not the requests that wait: a request
// says that one vnode found no receiver, the CPU says how much work there is
// to carry.
type Reserve struct {
	// Machines reported, the cores they use and the cores they can use at
	// the target. A machine short of memory or disk, or whose own CPU is
	// not measured, carries what it carries and no more.
	Machines int     `json:"machines"`
	Used     float64 `json:"used_cores"`
	Capacity float64 `json:"capacity_cores"`
	// Ahead is the cores expected in use when a machine asked for now can
	// carry load: the sustained load and its growth over LoadSpan, which the
	// sustained load is behind, and BootLead. At most twice the sustained load.
	Ahead float64 `json:"ahead_cores"`
	// Short is the machines Ahead needs beyond those reported.
	Short int `json:"short"`
	// Ready is the admissible machines not promised to a spawn.
	Ready int `json:"ready"`
	// Warming is the empty machines that just registered and are not
	// admissible yet: supply to come, like a boot, counted once.
	Warming int `json:"warming"`
	// WaitingRemote records a request for which Place found no eligible
	// destination. A ready offer on its own donor cannot serve this request.
	WaitingRemote bool `json:"waiting_remote,omitempty"`
}

// Boots is how many machines must be booting or boot now. The hook subtracts
// the boots it already accepted and applies the machine cap. A fleet with
// CPU to spare whose request found no receiver starts one machine, unless
// one is warming: its receivers are busy with joins that will end.
func (r Reserve) Boots() int {
	need := r.Short
	if r.WaitingRemote {
		need = max(need, 1-r.Warming)
	}
	return max(0, need)
}

// Load is what the surveys of a fleet say of its CPU over time. Sustained is
// the least cores it used over the last LoadSpan, zero while it has not been
// surveyed for that long.
// Growth is the cores it gained per second lately; negative counts as none.
type Load struct {
	Sustained float64
	Growth    float64
}

// ReadyReserve sizes the fleet from the machines' facts. targetPct is the
// CPU a machine should not exceed, selected the target promised to the
// current spawn and fresh the machines that registered lately. It is unknown
// (false) when a fact is missing.
func ReadyReserve(machines []MachineFacts, selected string, targetPct float64, load Load, fresh map[string]bool) (Reserve, bool) {
	if len(machines) == 0 || math.IsNaN(targetPct) || targetPct <= 0 || targetPct > 100 || math.IsNaN(load.Growth) || math.IsInf(load.Growth, 0) || math.IsNaN(load.Sustained) {
		return Reserve{}, false
	}
	reserve := Reserve{Machines: len(machines)}
	cores := 0
	for _, m := range machines {
		ready, known := ReceiverOffer(m)
		if !known {
			return Reserve{}, false
		}
		used := float64(m.Cores) * m.CPUPct / 100
		capacity := float64(m.Cores) * targetPct / 100
		if !m.HostCPUOK || short(m) {
			capacity = min(capacity, used)
		}
		cores += m.Cores
		reserve.Used += used
		reserve.Capacity += capacity
		switch {
		case m.Machine == selected:
		case ready:
			reserve.Ready++
		case fresh[m.Machine] && warming(m):
			reserve.Warming++
		}
	}
	sustained := max(0, min(reserve.Used, load.Sustained))
	reserve.Ahead = sustained + min(sustained, max(0, load.Growth)*(LoadSpan+BootLead).Seconds())
	// A new machine is taken as the mean of those reported.
	each := float64(cores) / float64(len(machines)) * targetPct / 100
	reserve.Short = max(0, int(math.Ceil((reserve.Ahead-reserve.Capacity)/each-1e-9)))
	return reserve, true
}

// warming reports an empty machine that only its CPU keeps from being a
// target: the CPU of its own start, which falls without anyone acting.
func warming(m MachineFacts) bool {
	return m.Running == 0 && m.Receiving == 0 && m.Free > 0 && !short(m)
}
