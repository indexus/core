package autoscale

import (
	"testing"
)

// fleet is n machines of four cores at the same CPU, with memory and disk
// to spare.
func fleet(n int, cpu float64) []MachineFacts {
	machines := make([]MachineFacts, n)
	for i := range machines {
		machines[i] = MachineFacts{Machine: string(rune('a' + i)), Running: 2, Free: 3, Cores: 4, CPUOK: true, HostCPUOK: true, CPUPct: cpu,
			MemOK: true, MemFreePct: 70, DiskOK: true, DiskFreePct: 70}
	}
	return machines
}

// seen is the load of machines that used what they use now for ten seconds.
func seen(machines []MachineFacts, growth float64) Load {
	used := 0.0
	for _, m := range machines {
		used += float64(m.Cores) * m.CPUPct / 100
	}
	return Load{Sustained: used, Growth: growth}
}

// BOOT-1: the machines to start follow the CPU in use. Requests that wait
// add nothing to it.
func TestReserveSizesTheFleetFromItsLoad(t *testing.T) {
	for _, c := range []struct {
		machines int
		cpu      float64
		short    int
	}{
		{4, 25, 0}, // 4 cores used, 8 at the target
		{4, 50, 0}, // exactly at the target
		{4, 51, 1}, // 8.16 cores: one machine more
		{4, 75, 2}, // 12 cores: six machines
		{4, 100, 4},
		{17, 27, 0}, // the fleet of 2026-11-30 at its stop
		{2, 100, 2},
	} {
		reserve, ok := ReadyReserve(fleet(c.machines, c.cpu), "", 50, seen(fleet(c.machines, c.cpu), 0), nil)
		if !ok || reserve.Short != c.short || reserve.Boots() != c.short {
			t.Fatalf("%d machines at %.0f%%: %+v known=%v, want %d short", c.machines, c.cpu, reserve, ok, c.short)
		}
	}
}

// A load that grows is sized where it will be when a machine asked for now
// can carry it, and never beyond its double.
func TestReserveLeadsALoadThatGrows(t *testing.T) {
	machines := fleet(4, 50) // 8 cores in use, at the target
	short := func(growth float64) int {
		reserve, _ := ReadyReserve(machines, "", 50, seen(machines, growth), nil)
		return reserve.Short
	}
	// A doubling in 90 s: 8 cores more in 90 s, 3.6 in the 40 s of the lead.
	if got := short(8.0 / 90); got != 2 {
		t.Fatalf("a doubling in 90 s leads by %d machines, want 2", got)
	}
	if got := short(8.0 / 40); got != 4 {
		t.Fatalf("a doubling in one lead leads by %d machines, want 4", got)
	}
	if got := short(100); got != 4 {
		t.Fatalf("a spike leads by %d machines: more than a doubling", got)
	}
	if got := short(-1); got != 0 {
		t.Fatalf("a load that falls leads by %d machines", got)
	}
}

// A load that was not seen for ten seconds starts no machine, and a burst
// counts for what the fleet used before it.
func TestReserveIgnoresABurst(t *testing.T) {
	machines := fleet(4, 100)
	if reserve, ok := ReadyReserve(machines, "", 50, Load{}, nil); !ok || reserve.Short != 0 || reserve.Used != 16 {
		t.Fatalf("a first survey at 100%% booted machines: %+v", reserve)
	}
	if reserve, _ := ReadyReserve(machines, "", 50, Load{Sustained: 10, Growth: 100}, nil); reserve.Short != 6 {
		t.Fatalf("10 cores sustained, doubling: %+v, want 6 short", reserve) // 20 ahead, 8 at the target
	}
	// What was sustained and is gone counts no more than what is used now.
	if reserve, _ := ReadyReserve(fleet(4, 25), "", 50, Load{Sustained: 16}, nil); reserve.Short != 0 {
		t.Fatalf("a load that left booted machines: %+v", reserve)
	}
}

// A machine short of memory or disk lends none of its idle CPU.
func TestReserveCountsNoHeadroomOnAShortMachine(t *testing.T) {
	machines := fleet(4, 60) // 9.6 cores in use, 8 at the target: one short
	if reserve, _ := ReadyReserve(machines, "", 50, seen(machines, 0), nil); reserve.Short != 1 {
		t.Fatalf("reserve=%+v", reserve)
	}
	machines = append(machines, fleet(1, 0)[0])
	machines[4].Machine, machines[4].Running = "spare", 0
	if reserve, _ := ReadyReserve(machines, "", 50, seen(machines, 0), nil); reserve.Short != 0 || reserve.Ready != 1 {
		t.Fatalf("a spare machine did not cover the load: %+v", reserve)
	}
	machines[4].DiskFreePct = 10
	if reserve, _ := ReadyReserve(machines, "", 50, seen(machines, 0), nil); reserve.Short != 1 || reserve.Ready != 0 {
		t.Fatalf("a machine short of disk covered the load: %+v", reserve)
	}
	machines[4].DiskFreePct, machines[4].MemOK = 70, false
	if _, ok := ReadyReserve(machines, "", 50, seen(machines, 0), nil); ok {
		t.Fatal("unknown RAM passed as known")
	}
}

// A machine counts once: ready, warming, or a destination (none).
func TestReadyReserveCountsAMachineOnce(t *testing.T) {
	empty := MachineFacts{Running: 0, Free: 5, Cores: 4, CPUOK: true, HostCPUOK: true, MemOK: true, MemFreePct: 70, DiskOK: true, DiskFreePct: 70}
	named := func(name string, cpu float64, receiving int) MachineFacts {
		m := empty
		m.Machine, m.CPUPct, m.Receiving = name, cpu, receiving
		return m
	}
	// ready: admissible. boot: just registered, start-up CPU 25+43.75 > 60.
	// old: the same CPU on a machine that is not fresh. dest: just chosen.
	machines := []MachineFacts{named("ready", 0, 0), named("boot", 25, 0), named("old", 25, 0), named("dest", 0, 1), named("chosen", 0, 0)}
	reserve, ok := ReadyReserve(machines, "chosen", 50, seen(machines, 0), map[string]bool{"boot": true, "dest": true, "ready": true})
	if !ok || reserve.Ready != 1 || reserve.Warming != 1 || reserve.Short != 0 || reserve.Boots() != 0 {
		t.Fatalf("reserve=%+v boots=%d", reserve, reserve.Boots())
	}
	short := named("boot", 25, 0)
	short.DiskFreePct = 10 // will not become a target by waiting
	if reserve, _ := ReadyReserve([]MachineFacts{short}, "", 50, Load{}, map[string]bool{"boot": true}); reserve.Warming != 0 {
		t.Fatalf("a machine short of disk counted as warming: %+v", reserve)
	}
}

// A request that found no receiver in a fleet with CPU to spare starts one
// machine, and none while one is warming: its receivers are busy with joins.
func TestReserveStartsOneMachineForARequestNobodyCanReceive(t *testing.T) {
	machines := fleet(4, 27)
	reserve, _ := ReadyReserve(machines, "", 50, seen(machines, 0), nil)
	if reserve.Boots() != 0 {
		t.Fatalf("a fleet with CPU to spare boots %d machines unasked", reserve.Boots())
	}
	reserve.WaitingRemote = true
	if reserve.Boots() != 1 {
		t.Fatalf("a request without receiver boots %d machines, want 1", reserve.Boots())
	}
	reserve.Warming = 1
	if reserve.Boots() != 0 {
		t.Fatalf("%d machines boot while one is warming", reserve.Boots())
	}
	// The load decides once the fleet is short, however many requests wait.
	hot, _ := ReadyReserve(fleet(4, 100), "", 50, seen(fleet(4, 100), 0), nil)
	hot.WaitingRemote, hot.Warming = true, 1
	if hot.Boots() != 4 {
		t.Fatalf("a short fleet boots %d machines, want 4", hot.Boots())
	}
}
