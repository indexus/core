package protocol

import "testing"

func TestPlanHasNoStart(t *testing.T) {
	var p Plan
	if !p.Delta().Empty() && len(p.Changes) != 0 {
		t.Fatal("empty plan must not list moves")
	}
}

func TestDeferredPlannersAreNotWired(t *testing.T) {
	if _, err := PlanSkeletonRefine(HotInput{}); err != ErrNotWired {
		t.Fatalf("skeleton refine: %v", err)
	}
	if _, err := PlanSkeletonMerge(HotInput{}); err != ErrNotWired {
		t.Fatalf("skeleton merge: %v", err)
	}
}
