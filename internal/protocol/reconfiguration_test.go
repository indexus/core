package protocol

import "testing"

func TestColdReconfigurationHotSplitPreemptsTouchedVNode(t *testing.T) {
	a := bitID(1)
	b := bitID(2)
	plan := TransitionPlan{
		Region: Prefix{}, BaseDigest: [32]byte{1}, HotEpoch: 4,
		Move:   []MoveVNodeOp{{VNode: a, From: "m1", To: "m2"}},
		Retire: []RetireVNodeOp{{VNode: b}},
	}
	cold := NewColdReconfiguration(plan)
	if err := cold.Start([32]byte{1}, 4); err != nil {
		t.Fatal(err)
	}
	if cold.OnHotSplit(a, 5) != true {
		t.Fatal("hot split should preempt touched cold plan")
	}
	if cold.State != ColdPreemptRequested {
		t.Fatalf("unexpected state %v", cold.State)
	}

	m := &Move{State: Ready}
	if got := DecidePreemption(m, cold); got != AbortAndRelease {
		t.Fatalf("prepared cold handoff should abort, got %v", got)
	}
	m.State = IntentPersisted
	if got := DecidePreemption(m, cold); got != FinishIrreversibleThenStop {
		t.Fatalf("transferred handoff must finish and stop, got %v", got)
	}
}

func TestColdReconfigurationUnrelatedHotSplitDoesNotPreempt(t *testing.T) {
	a := bitID(1)
	b := bitID(2)
	x := bitID(3)
	cold := NewColdReconfiguration(TransitionPlan{
		BaseDigest: [32]byte{2}, HotEpoch: 1,
		Move:   []MoveVNodeOp{{VNode: a, From: "m1", To: "m2"}},
		Retire: []RetireVNodeOp{{VNode: b}},
	})
	_ = cold.Start([32]byte{2}, 1)
	if cold.OnHotSplit(x, 2) {
		t.Fatal("unrelated hot split should not preempt")
	}
	if cold.State != ColdExecuting {
		t.Fatal("cold plan should keep running")
	}
}

func TestAbortMoveUnfreezesBeforeIrreversibleTransfer(t *testing.T) {
	m := NewMove(ZoneKey{Location: "0"}, "donor", "recv")
	if err := m.OpenMirrorThenSnapshot(1); err != nil {
		t.Fatal(err)
	}
	if m.State != Copying {
		t.Fatalf("state %v", m.State)
	}
	m.Abort()
	if m.State != Aborted {
		t.Fatalf("abort should mark aborted, got %v", m.State)
	}
	if m.Pipeline != nil && m.Pipeline.Frozen {
		t.Fatal("abort should not leave freeze latched for reversible work")
	}
}
