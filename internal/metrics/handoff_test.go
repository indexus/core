package metrics

import "testing"

func TestHandoffRetainsFailedPhaseUntilRetryAndDropsOnCompletion(t *testing.T) {
	const op = "phase-test"
	HandoffStarted(op, "receiver")
	HandoffPhase(op, "install")
	HandoffEnded(op, false)
	open.Lock()
	phase := open.phase[op]
	_, exists := open.since[op]
	open.Unlock()
	if !exists || phase.running || phase.name != "install" {
		t.Fatalf("failed phase lost: %+v", phase)
	}
	if attempt := HandoffStarted(op, "receiver"); attempt != 2 {
		t.Fatalf("attempt=%d", attempt)
	}
	HandoffPhase(op, "resume-installs")
	HandoffEnded(op, true)
	open.Lock()
	_, exists = open.phase[op]
	open.Unlock()
	if exists {
		t.Fatal("finished phase retained")
	}
}
