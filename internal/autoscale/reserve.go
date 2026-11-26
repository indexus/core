package autoscale

import "math"

// ReceiverOffer is one immediately admissible incoming join, not a slot count.
func ReceiverOffer(m MachineFacts) (ready, known bool) {
	if !m.CPUOK || m.Cores <= 0 || !m.MemOK || !m.DiskOK {
		return false, false
	}
	return refusal(m) == "", true
}

// Reserve is the arithmetic of the ready reserve, in receiver offers: one
// machine supplies one offer, whatever its free slots.
type Reserve struct {
	// Floor is the offers the percentage of observed fleet CPU asks to keep.
	Floor int `json:"floor"`
	// Pending is the distinct requests waiting for a machine: one offer each.
	Pending int `json:"pending"`
	// Ready is the admissible machines not promised to a spawn.
	Ready int `json:"ready"`
	// Warming is the empty machines that just registered and are not
	// admissible yet: supply to come, like a boot, counted once.
	Warming int `json:"warming"`
}

// Boots is how many machines must be booting or boot now: what the pending
// requests and the floor ask for, less what is ready or warming. The hook
// subtracts the boots it already accepted and applies the machine cap.
func (r Reserve) Boots() int { return max(0, r.Floor+r.Pending-r.Ready-r.Warming) }

// ReadyReserve counts the reserve from the machines' facts, with the same
// conservative receiver budget as admission. selected is the target promised
// to the current spawn, pending the distinct requests waiting for a machine,
// and fresh the machines that registered lately. A machine is counted in one
// term at most: selected or still receiving, it is a destination and counts
// in none. It is unknown (false) when a fact is missing.
func ReadyReserve(machines []MachineFacts, selected string, pct float64, pending int, fresh map[string]bool) (Reserve, bool) {
	if len(machines) == 0 || math.IsNaN(pct) || math.IsInf(pct, 0) || pct < 0 || pct > 100 {
		return Reserve{}, false
	}
	reserve := Reserve{Pending: pending}
	used := 0.0
	for _, m := range machines {
		ready, known := ReceiverOffer(m)
		if !known {
			return Reserve{}, false
		}
		used += float64(m.Cores) * m.CPUPct / 100
		switch {
		case m.Machine == selected:
		case ready:
			reserve.Ready++
		case fresh[m.Machine] && warming(m):
			reserve.Warming++
		}
	}
	reserve.Floor = int(math.Ceil(used * pct / 100 / receiverCores))
	return reserve, true
}

// warming reports an empty machine that only its CPU keeps from being a
// target: the CPU of its own start, which falls without anyone acting.
func warming(m MachineFacts) bool {
	return m.Running == 0 && m.Receiving == 0 && m.Free > 0 && !short(m)
}
