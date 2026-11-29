package indexus

import (
	"context"
	"testing"
	"time"
)

// While cold folds are held, a cool vnode schedules none; releasing the hold
// restores the schedule. Unlike HoldMaintenance, nothing else is held.
func TestHeldColdFoldsSchedulesNoNewFold(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := coldCluster(t, ctx, 255, 127)
	node := f.nodes[1]
	config := CausalCompactionConfig{CoolFor: 10 * time.Millisecond, Interval: 10 * time.Millisecond, Timeout: 15 * time.Second}
	if err := node.EnableCausalCompaction(config); err != nil {
		t.Fatal(err)
	}
	defer func() {
		node.DisableCausalCompaction()
		eventually(t, "cold fold worker stopped", func() bool { return !node.mesh.compactionRunning.Load() })
	}()

	node.HoldColdFolds(true)
	if !node.ColdFoldsHeld() {
		t.Fatal("the hold is not reported")
	}
	// The cool meter judges whole seconds: after one, the next reconcile
	// would schedule the fold at once if nothing held it.
	time.Sleep(1100 * time.Millisecond)
	for i := 0; i < 30; i++ {
		_ = node.Update()
		time.Sleep(5 * time.Millisecond)
	}
	if node.mesh.lastColdAttempt.Load() != 0 {
		t.Fatal("a cold fold was scheduled while folds were held")
	}
	node.HoldColdFolds(false)
	eventually(t, "cold fold scheduled once the hold is released", func() bool {
		_ = node.Update()
		return node.mesh.lastColdAttempt.Load() != 0
	})
}
