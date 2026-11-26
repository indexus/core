package autoscale

import (
	"strings"
	"testing"
)

// machine is a 4-core host with two slots and plenty of memory and disk.
func machine(name string, running, receiving int, cpu float64, vnodes ...string) MachineFacts {
	return MachineFacts{Machine: name, Running: running, Free: 2 - running, Receiving: receiving, VNodes: vnodes,
		Cores: 4, CPUPct: cpu, CPUOK: true, MemFreePct: 80, MemOK: true, DiskFreePct: 80, DiskOK: true}
}

func with(m MachineFacts, change func(*MachineFacts)) MachineFacts {
	change(&m)
	return m
}

func TestPlace(t *testing.T) {
	// On 4 cores a receiver is budgeted 1.75 cores = 43.75 %: a machine is a
	// target up to 60 - 43.75 = 16.25 % CPU.
	cases := []struct {
		name     string
		machines []MachineFacts
		donor    string
		canBoot  bool
		kind     string
		machine  string
		reason   string // must be part of the reason
	}{
		{name: "nothing reported", canBoot: true, reason: "no machine reported"},
		{
			name:     "local when the donor machine keeps headroom with the receiver",
			machines: []MachineFacts{machine("a", 1, 0, 15, "hot"), machine("b", 0, 0, 0)},
			donor:    "hot", canBoot: true, kind: PlaceLocal, machine: "a", reason: "donor machine keeps headroom",
		},
		{
			name:     "a hot donor machine is skipped for an empty machine",
			machines: []MachineFacts{machine("a", 1, 0, 49, "hot"), machine("b", 0, 0, 0)},
			donor:    "hot", canBoot: true, kind: PlaceNew, machine: "b", reason: "empty machine",
		},
		{
			name:     "an empty machine is preferred to a busy one with headroom",
			machines: []MachineFacts{machine("a", 1, 0, 49, "hot"), machine("b", 1, 0, 5), machine("c", 0, 0, 0)},
			donor:    "hot", canBoot: true, kind: PlaceNew, machine: "c",
		},
		{
			name:     "without an empty machine, the least loaded with headroom",
			machines: []MachineFacts{machine("a", 1, 0, 49, "hot"), machine("b", 1, 0, 15), machine("c", 1, 0, 10)},
			donor:    "hot", canBoot: true, kind: PlaceExisting, machine: "c", reason: "least loaded",
		},
		{
			name:     "not hot, but hot with a receiver: skipped",
			machines: []MachineFacts{machine("a", 1, 0, 49, "hot"), machine("b", 1, 0, 40)},
			donor:    "hot", canBoot: true, kind: PlaceNew, machine: "", reason: "wait for a new machine",
		},
		{
			name:     "no second receiver on a machine while the first still joins",
			machines: []MachineFacts{machine("a", 1, 0, 49, "hot"), machine("b", 1, 1, 5)},
			donor:    "hot", canBoot: true, kind: PlaceNew, machine: "", reason: "wait for a new machine",
		},
		{
			name:     "a joining vnode on the donor machine forbids local",
			machines: []MachineFacts{machine("a", 1, 1, 5, "hot"), machine("b", 1, 0, 10)},
			donor:    "hot", canBoot: true, kind: PlaceExisting, machine: "b",
		},
		{
			name: "low disk is no target",
			machines: []MachineFacts{machine("a", 1, 0, 49, "hot"),
				with(machine("b", 0, 0, 0), func(m *MachineFacts) { m.DiskFreePct = 20 }), machine("c", 1, 0, 10)},
			donor: "hot", canBoot: true, kind: PlaceExisting, machine: "c",
		},
		{
			name: "low memory is no target",
			machines: []MachineFacts{machine("a", 1, 0, 49, "hot"),
				with(machine("b", 0, 0, 0), func(m *MachineFacts) { m.MemFreePct = 30 }), machine("c", 1, 0, 10)},
			donor: "hot", canBoot: true, kind: PlaceExisting, machine: "c",
		},
		{
			name: "an unknown memory or disk reading is not checked",
			machines: []MachineFacts{machine("a", 1, 0, 49, "hot"),
				with(machine("b", 0, 0, 0), func(m *MachineFacts) { m.MemOK, m.MemFreePct, m.DiskOK, m.DiskFreePct = false, 0, false, 0 })},
			donor: "hot", canBoot: true, kind: PlaceNew, machine: "b",
		},
		{
			name:     "a full machine is no target",
			machines: []MachineFacts{machine("a", 2, 0, 10, "hot", "other"), machine("b", 1, 0, 10)},
			donor:    "hot", canBoot: true, kind: PlaceExisting, machine: "b",
		},
		{
			name:     "more cores make the same receiver cheaper",
			machines: []MachineFacts{with(machine("a", 1, 0, 49, "hot"), func(m *MachineFacts) { m.Cores = 16 })},
			donor:    "hot", canBoot: true, kind: PlaceLocal, machine: "a",
		},
		{
			name:     "unknown donor: never local, still placed",
			machines: []MachineFacts{machine("a", 1, 0, 5, "x"), machine("b", 1, 0, 20, "y")},
			donor:    "elsewhere", canBoot: true, kind: PlaceExisting, machine: "a",
		},
		{
			name:     "cap reached: does not bypass CPU headroom",
			machines: []MachineFacts{machine("a", 1, 0, 60, "hot"), machine("b", 1, 0, 40), machine("c", 1, 1, 10)},
			donor:    "hot", canBoot: false, kind: "", machine: "", reason: "machine cap reached",
		},
		{
			name:     "cap reached: does not admit a second receiver",
			machines: []MachineFacts{machine("a", 2, 0, 60, "hot", "other"), machine("c", 1, 1, 10)},
			donor:    "hot", canBoot: false, kind: "", machine: "", reason: "machine cap reached",
		},
		{
			name: "cap reached: does not use an overloaded donor instead of a short disk",
			machines: []MachineFacts{machine("a", 1, 0, 60, "hot"),
				with(machine("b", 0, 0, 0), func(m *MachineFacts) { m.DiskFreePct = 5 })},
			donor: "hot", canBoot: false, kind: "", machine: "", reason: "machine cap reached",
		},
		{
			name: "every machine short of disk, the empty one too: booting does not help",
			machines: []MachineFacts{with(machine("a", 1, 0, 60, "hot"), func(m *MachineFacts) { m.DiskFreePct = 6 }),
				with(machine("b", 0, 0, 0), func(m *MachineFacts) { m.DiskFreePct = 6 })},
			donor: "hot", canBoot: true, kind: "", machine: "", reason: "an empty machine is already short",
		},
		{
			name:     "cap reached and no slot: nothing is placed",
			machines: []MachineFacts{machine("a", 2, 0, 60, "hot", "other")},
			donor:    "hot", canBoot: false, kind: "", machine: "", reason: "no free slot",
		},
		{
			name: "facts missing on one machine: the slot-count rule",
			machines: []MachineFacts{machine("a", 1, 0, 5, "hot"), {Machine: "old", Running: 0, Free: 2},
				machine("c", 0, 0, 0)},
			donor: "hot", canBoot: true, kind: PlaceSlots, machine: "old", reason: "no resource facts from old",
		},
		{
			name:     "facts missing and no slot",
			machines: []MachineFacts{{Machine: "old", Running: 2, Free: 0}},
			donor:    "hot", canBoot: true, kind: "", machine: "", reason: "no free slot",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := Place(c.machines, c.donor, c.canBoot)
			if got.Kind != c.kind || got.Machine != c.machine || !strings.Contains(got.Reason, c.reason) || got.Reason == "" {
				t.Fatalf("Place = %+v, want kind %q on %q with reason containing %q", got, c.kind, c.machine, c.reason)
			}
		})
	}
}

// The run of 2026-11-26: machines of 4 vCPU and 2 slots, donors at 28-49 %,
// three spare machines up and empty. No machine may get two receivers while
// a spare is free. The donor at 15 % keeps headroom (15 + 43.75 <= 60) and
// is given its own machine; the others each get a spare.
func TestPlaceSpreadsReceiversOverSpares(t *testing.T) {
	machines := []MachineFacts{
		machine("d1", 1, 0, 49, "v1"), machine("d2", 1, 0, 15, "v2"), machine("d3", 1, 0, 35, "v3"),
		machine("s1", 0, 0, 0), machine("s2", 0, 0, 0), machine("s3", 0, 0, 0),
	}
	want := []Placement{{Kind: PlaceNew, Machine: "s1"}, {Kind: PlaceLocal, Machine: "d2"}, {Kind: PlaceNew, Machine: "s2"}, {Kind: PlaceNew, Machine: "s3"}}
	for n, donor := range []string{"v1", "v2", "v3", "v1"} {
		got := Place(machines, donor, true)
		if got.Kind != want[n].Kind || got.Machine != want[n].Machine {
			t.Fatalf("request %d by %s: %+v, want %+v", n, donor, got, want[n])
		}
		for i := range machines {
			if machines[i].Machine != got.Machine {
				continue
			}
			if machines[i].Receiving > 0 {
				t.Fatalf("donor %s: second receiver on %s", donor, got.Machine)
			}
			machines[i].Running++
			machines[i].Free--
			machines[i].Receiving++
		}
	}
	// One more request finds every machine paying for a join: it waits.
	if got := Place(machines, "v3", true); got.Kind != PlaceNew || got.Machine != "" {
		t.Fatalf("last request: %+v", got)
	}
}

// A paid-machine cap must never turn an inadmissible target into a target.
func TestSixtyPercentHeadroomAtBoundary(t *testing.T) {
	for _, canBoot := range []bool{false, true} {
		for _, cpu := range []float64{16.25, 16.251} {
			m := machine("a", 1, 0, cpu, "donor")
			got := Place([]MachineFacts{m}, "donor", canBoot)
			if cpu == 16.25 && got.Machine != "a" {
				t.Fatalf("exactly60%% refused: %+v", got)
			}
			if cpu > 16.25 && got.Machine != "" {
				t.Fatalf("over60%% admitted with canBoot=%v: %+v", canBoot, got)
			}
		}
	}
	a := New(Config{})
	c := a.Config()
	if c.CPULimitPct != 60 || c.DiskMinFreePct != 40 {
		t.Fatalf("default headroom: cpu=%v diskfree=%v", c.CPULimitPct, c.DiskMinFreePct)
	}
}
