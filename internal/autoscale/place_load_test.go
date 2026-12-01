package autoscale

import "testing"

// RELIEF-LOAD-1: a young vnode carrying many writes on a young host has few
// items; by items no existing machine relieves it, by load a cool one does.
func TestAHotYoungVNodeFindsACoolMachineByLoad(t *testing.T) {
	young := MachineFacts{Machine: "young", Running: 1, Free: 3, Cores: 4, CPUPct: 30, CPUOK: true,
		HostCPUPct: 30, HostCPUOK: true, MemFreePct: 90, MemOK: true, DiskFreePct: 90, DiskOK: true,
		ResourceManaged: true, VNodes: []string{"2q7v"}, Items: map[string]int64{"2q7v": 20000}}
	old := MachineFacts{Machine: "old", Running: 2, Free: 2, Cores: 4, CPUPct: 22, CPUOK: true,
		HostCPUPct: 22, HostCPUOK: true, MemFreePct: 90, MemOK: true, DiskFreePct: 90, DiskOK: true,
		ResourceManaged: true, ReceiverReserveCores: 0.5, VNodes: []string{"a", "b"}, Items: map[string]int64{"a": 90000, "b": 80000}}
	machines := []MachineFacts{young, old}
	if p := Place(machines, "2q7v", true); p.Machine != "" {
		t.Fatalf("by items the old machine was taken: %+v", p)
	}
	if p := PlaceWith(machines, "2q7v", true, true); p.Machine != "old" {
		t.Fatalf("by load the cool machine was not taken: %+v", p)
	}
	hot := old
	hot.CPUPct, hot.HostCPUPct = 52, 52
	if p := PlaceWith([]MachineFacts{young, hot}, "2q7v", true, true); p.Machine != "" {
		t.Fatalf("by load a machine over its target was taken: %+v", p)
	}
}
