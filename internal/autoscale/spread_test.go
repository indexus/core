package autoscale

import (
	"fmt"
	"testing"
	"time"
)

// SPLIT-SPREAD-1: each vnode keeps its own threshold, drawn in [w, (1+s)·w],
// and the thresholds of many vnodes cover that range.
func TestEachVNodeDrawsItsOwnWriteThreshold(t *testing.T) {
	if got := SpreadLimit(100, 0, "a"); got != 100 {
		t.Fatalf("no spread: %v, want 100", got)
	}
	if got := SpreadLimit(100, 1, ""); got != 100 {
		t.Fatalf("no name: %v, want 100", got)
	}
	lo, hi := 1e9, 0.0
	for i := range 1000 {
		name := fmt.Sprintf("vnode-%d", i)
		v := SpreadLimit(100, 1, name)
		if v != SpreadLimit(100, 1, name) {
			t.Fatalf("%s draws two thresholds", name)
		}
		if v < 100 || v >= 200 {
			t.Fatalf("%s: %v outside [100, 200)", name, v)
		}
		lo, hi = min(lo, v), max(hi, v)
	}
	if lo > 105 || hi < 195 {
		t.Fatalf("thresholds in [%v, %v], want them across [100, 200)", lo, hi)
	}
}

// A vnode with a spread threshold fires at its own threshold, not at the base.
func TestWritesFireAtTheVNodeThreshold(t *testing.T) {
	a := New(Config{WritesLimit: 100, WritesSpread: 1})
	now := time.Unix(1_000_000, 0)
	name := ""
	for i := range 100 {
		if n := fmt.Sprintf("v%d", i); SpreadLimit(100, 1, n) > 150 {
			name = n
			break
		}
	}
	in := Input{SelfName: name, WriteRate: 120}
	if a.ownSignal(in, now) != "" {
		t.Fatalf("%s fired at 120 writes/s with a threshold of %.0f", name, SpreadLimit(100, 1, name))
	}
	in.WriteRate = 210
	if a.ownSignal(in, now) != "writes" {
		t.Fatalf("%s did not fire at 210 writes/s", name)
	}
}
