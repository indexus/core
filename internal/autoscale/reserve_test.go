package autoscale

import "testing"

func TestReadyReserveCountsResourceOffersNotFreeSlots(t *testing.T) {
	loaded := MachineFacts{Machine: "loaded", Running: 5, Cores: 4, CPUOK: true, CPUPct: 50, MemOK: true, MemFreePct: 70, DiskOK: true, DiskFreePct: 70}
	spare := loaded
	spare.Machine, spare.Running, spare.Free, spare.CPUPct = "spare", 0, 5, 0
	// Eight loaded hosts need ceil(16 cores * .15 / 1.75) = 2 offers.
	machines := make([]MachineFacts, 8)
	for i := range machines {
		machines[i] = loaded
	}
	machines = append(machines, spare)
	if got, ok := ReadyReserveDeficit(machines, "", 15); !ok || got != 1 {
		t.Fatalf("deficit=%d known=%v", got, ok)
	}
	if got, _ := ReadyReserveDeficit(machines, "spare", 15); got != 2 {
		t.Fatalf("promised target counted as spare: %d", got)
	}
	spare.CPUPct = 20 // 20+43.75 > 60: five free slots offer no receiver.
	machines[8] = spare
	if got, _ := ReadyReserveDeficit(machines, "", 15); got != 2 {
		t.Fatalf("overloaded spare counted: %d", got)
	}
	machines[8].MemOK = false
	if _, ok := ReadyReserveDeficit(machines, "", 15); ok {
		t.Fatal("unknown RAM passed as ready")
	}
}
