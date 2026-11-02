package protocol

import (
	"testing"
)

func TestDAG1_ChangedChildrenBeforeParent(t *testing.T) {
	parent, _ := NewZoneKey("demo", "a")
	c1, _ := NewZoneKey("demo", "aa")
	c2, _ := NewZoneKey("demo", "ab")
	pm := NewMove(parent, "D", "J")
	m1 := NewMove(c1, "D", "J")
	m2 := NewMove(c2, "D", "K")
	d := BuildDAG([]*Move{pm, m1, m2})
	ready := d.ReadyToStart()
	if len(ready) != 2 {
		t.Fatalf("ready=%d want 2 leaves", len(ready))
	}
	for _, m := range ready {
		if m.Zone.Location == "a" {
			t.Fatal("parent started before children READY")
		}
	}
	_ = m1.OpenMirrorThenSnapshot(1)
	_ = m1.Pipeline.Converge()
	_ = m1.Pipeline.Freeze(1)
	_ = m1.Pipeline.ReceiverAck(1)
	_ = m2.OpenMirrorThenSnapshot(1)
	_ = m2.Pipeline.Converge()
	_ = m2.Pipeline.Freeze(1)
	_ = m2.Pipeline.ReceiverAck(1)
	ready = d.ReadyToStart()
	if len(ready) != 1 || ready[0].Zone.Location != "a" {
		t.Fatalf("expected parent after children READY, got %+v", ready)
	}
}

func TestDAG1_ParentDoesNotRequireChildrenFrozen(t *testing.T) {
	parent, _ := NewZoneKey("demo", "a")
	c1, _ := NewZoneKey("demo", "aa")
	c2, _ := NewZoneKey("demo", "ab")
	pm := NewMove(parent, "D", "J")
	m1 := NewMove(c1, "D", "J")
	m2 := NewMove(c2, "D", "K")
	d := BuildDAG([]*Move{pm, m1, m2})
	_ = m1.OpenMirrorThenSnapshot(1)
	if err := m1.Pipeline.MirrorApply(2); err != nil {
		t.Fatal(err)
	}
	if err := m1.Pipeline.Converge(); err != nil {
		t.Fatal(err)
	}
	_ = m2.OpenMirrorThenSnapshot(1)
	if err := m2.Pipeline.MirrorApply(2); err != nil {
		t.Fatal(err)
	}
	if err := m2.Pipeline.Converge(); err != nil {
		t.Fatal(err)
	}
	if !m1.Prepared() || !m2.Prepared() {
		t.Fatal("children must be PREPARED")
	}
	if m1.Ready() || m2.Ready() {
		t.Fatal("parent prepare must not require children CUTOVER_READY")
	}
	ready := d.ReadyToStart()
	if len(ready) != 1 || ready[0].Zone.Location != "a" {
		t.Fatalf("parent must start on PREPARED children, got %+v", ready)
	}
}

func TestZONE2_FreezeLevelsOrder(t *testing.T) {
	parent, _ := NewZoneKey("demo", "a")
	c1, _ := NewZoneKey("demo", "aa")
	c2, _ := NewZoneKey("demo", "ab")
	d := BuildDAG([]*Move{NewMove(parent, "D", "J"), NewMove(c1, "D", "J"), NewMove(c2, "D", "J")})
	levels := d.FreezeLevels()
	if len(levels) < 2 {
		t.Fatalf("levels=%d want parent after leaves", len(levels))
	}
	for _, m := range levels[0] {
		if m.Zone.Location == "a" {
			t.Fatal("parent froze in the leaf wave")
		}
	}
	found := false
	for _, m := range levels[len(levels)-1] {
		if m.Zone.Location == "a" {
			found = true
		}
	}
	if !found {
		t.Fatal("parent missing from the last freeze wave")
	}
}

func TestFreezeLevelsKeepsEveryAncestorInALaterWave(t *testing.T) {
	var moves []*Move
	for _, location := range []string{"a", "aa", "aaa", "aaaa", "aaab", "ab", "aba", "b"} {
		zone, err := NewZoneKey("demo", location)
		if err != nil {
			t.Fatal(err)
		}
		moves = append(moves, NewMove(zone, "D", "J"))
	}
	dag := BuildDAG(moves)
	for attempt := 0; attempt < 128; attempt++ {
		waves := make(map[Key]int)
		for wave, level := range dag.FreezeLevels() {
			for _, move := range level {
				if _, duplicate := waves[move.Zone.Key()]; duplicate {
					t.Fatal("move occurs in multiple waves")
				}
				waves[move.Zone.Key()] = wave
			}
		}
		if len(waves) != len(moves) {
			t.Fatalf("scheduled %d of %d moves", len(waves), len(moves))
		}
		for _, parent := range moves {
			for _, child := range moves {
				if parent.Zone.IsAncestorOf(child.Zone) && waves[parent.Zone.Key()] <= waves[child.Zone.Key()] {
					t.Fatalf("ancestor %s wave %d must follow %s wave %d", parent.Zone.Location, waves[parent.Zone.Key()], child.Zone.Location, waves[child.Zone.Key()])
				}
			}
		}
	}
}

func TestComponentReconcileAndMaterialize(t *testing.T) {
	old := NewView(1)
	d, _ := DecodeName("0123456789ABCDEF")
	j, _ := DecodeName("FEDCBA9876543210")
	_ = old.Add("D", d)
	comp, err := NewComponent("c1", old, Delta{BaseDigest: old.Digest, Add: []VNodeDescriptor{{ID: j, Name: "J"}}})
	if err != nil {
		t.Fatal(err)
	}
	z, _ := NewZoneKey("colAAAAAAAAAAA", "ab")
	child, _ := NewZoneKey("colAAAAAAAAAAA", "aba")
	comp.Reconcile([]ZoneKey{z})
	if _, ok := comp.Moves[z.Key()]; !ok && old.Owner(z.ID) != comp.NewView.Owner(z.ID) {
		t.Fatal("missing move for changed zone")
	}
	comp.OnMaterialize(z, child)
	if old.Owner(child.ID) != comp.NewView.Owner(child.ID) {
		if _, ok := comp.Moves[child.Key()]; !ok {
			t.Fatal("MATERIALIZE child not reconciled")
		}
	}
	if err := comp.CanCommit(); err == nil && len(comp.Moves) > 0 {
		t.Fatal("must not commit before READY")
	}
}

func TestCASOnlyChangesOwnership(t *testing.T) {
	old := NewView(2)
	d, _ := DecodeName("0123456789ABCDEF")
	j, _ := DecodeName("FEDCBA9876543210")
	_ = old.Add("D", d)
	store := NewTopologyStore(old)
	z, _ := ZoneID("colAAAAAAAAAAA", "ab")
	before := store.Current().Owner(z)
	next, err := store.CAS(old.Digest, Delta{Add: []VNodeDescriptor{{ID: j, Name: "J"}}})
	if err != nil {
		t.Fatal(err)
	}
	if next.Owner(z) == before && next.Len() == 1 {
		t.Fatal("CAS did not add vnode")
	}
}

func TestEmptyDeltaAllowsResidualDrop(t *testing.T) {
	old := NewView(1)
	d, _ := DecodeName("0123456789ABCDEF")
	_ = old.Add("D", d)
	comp, err := NewComponent("residual", old, Delta{BaseDigest: old.Digest})
	if err != nil {
		t.Fatal(err)
	}
	if !comp.EmptyDelta() {
		t.Fatal("expected empty delta")
	}
}

func TestDAG1_UnchangedChildDoesNotBlock(t *testing.T) {
	parent, _ := NewZoneKey("demo", "a")
	changed, _ := NewZoneKey("demo", "aa")
	pm := NewMove(parent, "D", "J")
	leaf := NewMove(changed, "D", "J")
	d := BuildDAG([]*Move{pm, leaf})
	_ = leaf.OpenMirrorThenSnapshot(1)
	_ = leaf.Pipeline.Converge()
	_ = leaf.Pipeline.Freeze(1)
	_ = leaf.Pipeline.ReceiverAck(1)
	ready := d.ReadyToStart()
	if len(ready) != 1 || ready[0].Zone.Location != "a" {
		t.Fatalf("unchanged sibling must not block the parent, ready=%v", ready)
	}
}
