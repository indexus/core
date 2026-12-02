package autoscale

import (
	"math"
	"time"
)

// HOST-RELIEF-2: a hot machine sheds what brings it back to its target.
//
// A request under host pressure gives about half of the requester's cell
// (the dichotomy of buildPreferNears). One such piece per machine at a time,
// as HOST-RELIEF-1 had it, relieves a machine of four vnodes by an eighth of
// its load per join: under a steady ramp the machine never comes back (AWS,
// 2026-12-01: two hosts kept a third of the address space for 200 s). The
// machine needs as many pieces as its excess holds; they are prepared at
// once and copied one after the other (CopySlots), each handed over grain by
// grain, so the reads of a receiver always see whole zones.

// maxReliefPieces bounds the receivers one machine prepares at once.
const maxReliefPieces = 8

// ReliefPieces is how many receivers machine m needs so that its CPU comes
// back to target (a fraction of its cores), when each takes piece writes/s.
// It is 1 when the facts do not say: no CPU, no fresh applied rate, no
// piece, or no excess.
func ReliefPieces(m MachineFacts, target, piece float64, now time.Time) int {
	cpu, ok := m.HostCPUPct, m.HostCPUOK
	if !ok {
		cpu, ok = m.CPUPct, m.CPUOK
	}
	if !ok || target <= 0 || piece <= 0 || cpu/100 <= target || !m.AppliedRate.fresh(now) {
		return 1
	}
	excess := (1 - target/(cpu/100)) * m.AppliedRate.PerSecond
	n := int(math.Ceil(excess / piece))
	return max(1, min(n, max(1, m.Running), maxReliefPieces))
}

// ControlReliefPieces is how many receivers the control machine prepares at
// once: one per vnode it still runs, at most maxReliefPieces (CTRL-HOST-1).
func ControlReliefPieces(m MachineFacts) int {
	return max(1, min(m.Running, maxReliefPieces))
}
