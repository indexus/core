package protocol

import "testing"

func coincidentAncestorZones(t testing.TB) []ZoneKey {
	t.Helper()
	var zones []ZoneKey
	for _, location := range []string{"0", "00", "000"} {
		zone, err := NewZoneKey("0000000000000001", location)
		if err != nil {
			t.Fatal(err)
		}
		zones = append(zones, zone)
	}
	if zones[0].ID != zones[1].ID || zones[1].ID != zones[2].ID {
		t.Fatal("fixture must produce real coincident addresses")
	}
	return zones
}

func TestDAGPreservesCoincidentAncestorZones(t *testing.T) {
	zones := coincidentAncestorZones(t)
	var moves []*Move
	for _, zone := range zones {
		moves = append(moves, NewMove(zone, "D", "J"))
	}
	levels := BuildDAG(moves).FreezeLevels()
	if len(levels) != 3 {
		t.Fatalf("coincident addresses collapsed distinct zones: %d freeze waves, want 3", len(levels))
	}
	for i, level := range levels {
		if len(level) != 1 || level[0].Zone != zones[2-i] {
			t.Fatalf("wave %d did not preserve strict child-before-parent order: %+v", i, level)
		}
	}
}

func TestComponentKeepsCoincidentZoneMovesDistinct(t *testing.T) {
	zones := coincidentAncestorZones(t)
	old := mustView(t, VNodeDescriptor{Name: "D", ID: ID{255, 1}})
	component, err := NewComponent("aliases", old, Delta{BaseDigest: old.Digest, Add: []VNodeDescriptor{{Name: "J", ID: zones[0].ID}}})
	if err != nil {
		t.Fatal(err)
	}
	component.Reconcile(zones)
	if len(component.Moves) != 3 {
		t.Fatalf("three zone identities produced %d moves", len(component.Moves))
	}
	for _, zone := range zones {
		forceReady(t, component.EnsureMove(zone, "D", "J"))
	}
	if len(component.BuildIntent().Barriers) != 3 {
		t.Fatal("independent barriers were collapsed")
	}
}

func TestValidatePlanKeepsCoincidentZoneStatistics(t *testing.T) {
	zones := coincidentAncestorZones(t)
	old := mustView(t, VNodeDescriptor{Name: "D", ID: ID{255, 1}})
	stats := []ZoneStats{{Zone: zones[0], Items: 2, Bytes: 20}, {Zone: zones[1], Items: 3, Bytes: 30}}
	plan, err := ValidatePlan(old, TopologyPlan{BaseDigest: old.Digest, Add: []VNodeDescriptor{{Name: "J", ID: zones[0].ID}}}, stats)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Changes) != 2 || plan.Changes[0].Items != 2 || plan.Changes[1].Items != 3 {
		t.Fatalf("statistics were overwritten by address: %+v", plan.Changes)
	}
}

func TestForwardingKeepsCoincidentZonesDistinct(t *testing.T) {
	zones := coincidentAncestorZones(t)
	table := NewTable()
	table.Put(Trace{Zone: zones[0], TargetHint: ID{1}})
	table.Put(Trace{Zone: zones[1], TargetHint: ID{2}})
	if len(table.traces) != 2 {
		t.Fatal("forwarding collapsed distinct zones with the same address")
	}
	parent, ok := table.Get(zones[0].Key())
	if !ok || parent.TargetHint != (ID{1}) {
		t.Fatal("parent forwarding hint was overwritten")
	}
	table.Forget(zones[0].Key())
	child, ok := table.Get(zones[1].Key())
	if !ok || child.TargetHint != (ID{2}) {
		t.Fatal("forgetting a parent erased the child's hint")
	}
}
