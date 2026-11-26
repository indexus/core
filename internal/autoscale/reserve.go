package autoscale

import "math"

// ReceiverOffer is one immediately admissible incoming join, not a slot count.
func ReceiverOffer(m MachineFacts) (ready, known bool) {
	if !m.CPUOK || m.Cores <= 0 || !m.MemOK || !m.DiskOK {
		return false, false
	}
	return refusal(m) == "", true
}

// ReadyReserveDeficit converts a percentage of observed fleet CPU into ready
// receiver offers, using the same conservative receiver budget as admission.
// An eligible machine contributes one offer, irrespective of its free slots.
// Booting machines are accounted for separately by the hook, never as ready.
// selected is the target already promised to the current spawn.
func ReadyReserveDeficit(machines []MachineFacts, selected string, pct float64) (int, bool) {
	if len(machines) == 0 || math.IsNaN(pct) || math.IsInf(pct, 0) || pct < 0 || pct > 100 {
		return 0, false
	}
	used, offers := 0.0, 0
	for _, m := range machines {
		ready, known := ReceiverOffer(m)
		if !known {
			return 0, false
		}
		used += float64(m.Cores) * m.CPUPct / 100
		if m.Machine != selected && ready {
			offers++
		}
	}
	want := int(math.Ceil(used * pct / 100 / receiverCores))
	return max(0, want-offers), true
}
