package protocol

import (
	"testing"
)

const demoCol = "colAAAAAAAAAAA"

func mustZone(t *testing.T, loc string) ZoneKey {
	t.Helper()
	z, err := NewZoneKey(demoCol, loc)
	if err != nil {
		t.Fatal(err)
	}
	return z
}

func flipLow(id ID) ID {
	out := id
	out[Size-1] ^= 1
	if out == id {
		out[Size-2] ^= 1
	}
	return out
}

func forceReady(t *testing.T, m *Move) {
	t.Helper()
	if err := m.OpenMirrorThenSnapshot(1); err != nil {
		t.Fatal(err)
	}
	if err := m.Pipeline.Converge(); err != nil {
		t.Fatal(err)
	}
	if err := m.Pipeline.Freeze(1); err != nil {
		t.Fatal(err)
	}
	if err := m.Pipeline.ReceiverAck(1); err != nil {
		t.Fatal(err)
	}
}

func componentHas(c *ActivationComponent, name string) bool {
	for _, d := range c.Delta.Add {
		if d.Name == name {
			return true
		}
	}
	return false
}

func assertSafeActivate(t *testing.T, old, neu *View, c *ActivationComponent, zones []ZoneKey) {
	t.Helper()
	for _, z := range zones {
		got := c.NewView.Owner(z.ID)
		if got == old.Owner(z.ID) {
			continue
		}
		if got != neu.Owner(z.ID) {
			t.Fatalf("component %s would give %s owner %v, full view wants %v", c.ID, z.Location, got, neu.Owner(z.ID))
		}
	}
	stolen := c.StolenIfActivated(zones)
	if len(c.Moves) > 0 && len(stolen) != len(c.Moves) {
		t.Fatalf("component %s: stolen=%d moves=%d before READY", c.ID, len(stolen), len(c.Moves))
	}
	if err := c.CanCommit(); err == nil && len(c.Moves) > 0 {
		t.Fatalf("component %s committed before READY", c.ID)
	}
	for _, m := range c.Moves {
		forceReady(t, m)
	}
	if stolen = c.StolenIfActivated(zones); len(stolen) != 0 {
		t.Fatalf("component %s still steals %s after READY", c.ID, stolen[0].Location)
	}
	if err := c.CanCommit(); err != nil {
		t.Fatal(err)
	}
}

func independentLeafViews(t *testing.T, l1, l3 *ZoneKey, zones []ZoneKey) (*View, *View, []ZoneKey) {
	t.Helper()
	d := bitID(95)
	j1 := bitID(0)
	j3 := bitID(1)
	l1.ID, l3.ID = j1, j3
	out := append([]ZoneKey(nil), zones...)
	for i := range out {
		switch out[i].Location {
		case l1.Location:
			out[i].ID = j1
		case l3.Location:
			out[i].ID = j3
		default:
			out[i].ID = d
		}
	}
	old := NewView(1)
	if err := old.Add("D", d); err != nil {
		t.Fatal(err)
	}
	neu, err := Extend(old,
		VNodeDescriptor{ID: j1, Name: "J1"},
		VNodeDescriptor{ID: j3, Name: "J3"},
	)
	if err != nil {
		t.Fatal(err)
	}
	v1, _ := Extend(old, VNodeDescriptor{ID: j1, Name: "J1"})
	v3, _ := Extend(old, VNodeDescriptor{ID: j3, Name: "J3"})
	if v1.Owner(l1.ID) != j1 || v3.Owner(l3.ID) != j3 {
		t.Fatal("synthetic vnodes must capture their leaves")
	}
	if v1.Owner(l3.ID) != d || v3.Owner(l1.ID) != d {
		t.Fatal("synthetic J1/J3 must not steal the other leaf")
	}
	return old, neu, out
}

func TestACT2_ComponentsCoverValidatedPlan(t *testing.T) {
	l1 := mustZone(t, "aa")
	l3 := mustZone(t, "ba")
	zones := []ZoneKey{l1, l3, mustZone(t, "ab"), mustZone(t, "bb")}
	old, neu, zones := independentLeafViews(t, &l1, &l3, zones)
	comps, err := BuildActivationComponents(old, neu, zones)
	if err != nil {
		t.Fatal(err)
	}
	assertComponentsCover(t, old, neu, comps, zones)
}

func assertComponentsCover(t *testing.T, old, neu *View, comps []*ActivationComponent, zones []ZoneKey) {
	t.Helper()
	plan := map[ID]ID{}
	for _, z := range zones {
		if old.Owner(z.ID) != neu.Owner(z.ID) {
			plan[z.ID] = neu.Owner(z.ID)
		}
	}
	seen := map[ID]ComponentID{}
	for _, c := range comps {
		local := changedBy(old, c.NewView, zones)
		for _, z := range local {
			if prev, ok := seen[z.ID]; ok {
				t.Fatalf("zone %s in %s and %s", z.Location, prev, c.ID)
			}
			seen[z.ID] = c.ID
			if c.NewView.Owner(z.ID) != plan[z.ID] {
				t.Fatalf("component %s owner != plan", c.ID)
			}
		}
		for _, z := range zones {
			if c.NewView.Owner(z.ID) == old.Owner(z.ID) {
				continue
			}
			if c.NewView.Owner(z.ID) != neu.Owner(z.ID) {
				t.Fatalf("component %s moved %s off the validated plan", c.ID, z.Location)
			}
		}
	}
	if len(seen) != len(plan) {
		t.Fatalf("covered %d changed zones, plan has %d", len(seen), len(plan))
	}
}

func TestIndependentLeavesAreSeparateComponents(t *testing.T) {
	l1 := mustZone(t, "aa")
	l2 := mustZone(t, "ab")
	l3 := mustZone(t, "ba")
	l4 := mustZone(t, "bb")
	c1 := mustZone(t, "a")
	c2 := mustZone(t, "b")
	zones := []ZoneKey{l1, l2, l3, l4, c1, c2}
	old, neu, zones := independentLeafViews(t, &l1, &l3, zones)
	comps, err := BuildActivationComponents(old, neu, zones)
	if err != nil {
		t.Fatal(err)
	}
	if len(comps) != 2 {
		t.Fatalf("independent leaves must be 2 components, got %d", len(comps))
	}
	var sawJ1, sawJ3 bool
	for _, c := range comps {
		if len(c.Delta.Add) != 1 {
			t.Fatalf("independent component %s has %d vnodes", c.ID, len(c.Delta.Add))
		}
		if componentHas(c, "J1") {
			sawJ1 = true
		}
		if componentHas(c, "J3") {
			sawJ3 = true
		}
		assertSafeActivate(t, old, neu, c, zones)
	}
	if !sawJ1 || !sawJ3 {
		t.Fatal("missing J1 or J3 component")
	}
}

func TestCoupledSpawnSharesComponent(t *testing.T) {
	l1 := mustZone(t, "aa")
	child := mustZone(t, "aaa")
	zones := []ZoneKey{l1, child}

	old := NewView(1)
	d, err := DecodeName("0123456789ABCDEF")
	if err != nil {
		t.Fatal(err)
	}
	if err := old.Add("D", d); err != nil {
		t.Fatal(err)
	}
	j2 := l1.ID
	j1 := flipLow(l1.ID)
	neu, err := Extend(old,
		VNodeDescriptor{ID: j1, Name: "J1"},
		VNodeDescriptor{ID: j2, Name: "J2"},
	)
	if err != nil {
		t.Fatal(err)
	}
	if neu.Owner(l1.ID) == old.Owner(l1.ID) {
		t.Fatal("expected nested spawn to recapture l1")
	}
	comps, err := BuildActivationComponents(old, neu, zones)
	if err != nil {
		t.Fatal(err)
	}
	if len(comps) != 1 {
		t.Fatalf("coupled J1/J2 must share one component, got %d", len(comps))
	}
	if !componentHas(comps[0], "J1") || !componentHas(comps[0], "J2") {
		t.Fatalf("component %s missing J1 or J2", comps[0].ID)
	}
	assertSafeActivate(t, old, neu, comps[0], zones)
}

func TestActivateComponentNeverStealsNonReady(t *testing.T) {
	l1 := mustZone(t, "aa")
	l3 := mustZone(t, "ba")
	zones := []ZoneKey{l1, l3}
	old, neu, zones := independentLeafViews(t, &l1, &l3, zones)
	comps, err := BuildActivationComponents(old, neu, zones)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range comps {
		if stolen := c.StolenIfActivated(zones); len(stolen) == 0 && len(c.Moves) > 0 {
			t.Fatal("activating before READY must report stolen zones")
		}
		for _, z := range zones {
			if c.NewView.Owner(z.ID) == old.Owner(z.ID) {
				continue
			}
			if c.NewView.Owner(z.ID) != neu.Owner(z.ID) {
				t.Fatal("component assigned an intermediate owner")
			}
			if _, ok := c.Moves[z.Key()]; !ok {
				t.Fatal("changed zone missing from component Moves")
			}
		}
	}
}

func TestOnMaterializeRespectsParentFreeze(t *testing.T) {
	parent := mustZone(t, "aa")
	child := mustZone(t, "aaa")
	old := NewView(1)
	d, _ := DecodeName("0123456789ABCDEF")
	j := parent.ID
	_ = old.Add("D", d)
	comp, err := NewComponent("c1", old, Delta{
		BaseDigest: old.Digest,
		Add:        []VNodeDescriptor{{ID: j, Name: "J"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	comp.Reconcile([]ZoneKey{parent})
	pm, ok := comp.Moves[parent.Key()]
	if !ok {
		t.Fatal("parent move missing")
	}
	forceReady(t, pm)
	comp.OnMaterialize(parent, child)
	if _, ok := comp.Moves[child.Key()]; ok {
		t.Fatal("MATERIALIZE after parent READY/freeze must park")
	}
}

func TestIndependentComponentCommitsWithoutWaitingForSibling(t *testing.T) {
	l1 := mustZone(t, "aa")
	l3 := mustZone(t, "ba")
	zones := []ZoneKey{l1, l3}
	old, neu, zones := independentLeafViews(t, &l1, &l3, zones)
	comps, err := BuildActivationComponents(old, neu, zones)
	if err != nil {
		t.Fatal(err)
	}
	if len(comps) != 2 {
		t.Fatalf("got %d components", len(comps))
	}
	for _, m := range comps[0].Moves {
		forceReady(t, m)
	}
	if err := comps[0].CanCommit(); err != nil {
		t.Fatalf("first leaf must commit while sibling is still copying: %v", err)
	}
	if err := comps[1].CanCommit(); err == nil && len(comps[1].Moves) > 0 {
		t.Fatal("second leaf must not commit before its own READY")
	}
}
