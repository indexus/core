package autoscale

import (
	"testing"
	"time"
)

func TestReliefPiecesFollowTheExcessOfTheMachine(t *testing.T) {
	now := time.Now()
	hot := MachineFacts{Running: 5, HostCPUPct: 100, HostCPUOK: true,
		AppliedRate: &AppliedRate{PerSecond: 3600, AsOf: now}}
	// at 100 % for a 50 % target, half of 3 600 writes/s must leave: 1 800,
	// in pieces of 330 (half of a vnode at 660)
	if n := ReliefPieces(hot, 0.5, 330, now); n != 5 {
		t.Fatalf("pieces = %d, want 5 (capped by the vnodes it runs)", n)
	}
	hot.Running = 8
	if n := ReliefPieces(hot, 0.5, 330, now); n != 6 {
		t.Fatalf("pieces = %d, want 6", n)
	}
	hot.HostCPUPct = 60
	if n := ReliefPieces(hot, 0.5, 330, now); n != 2 {
		t.Fatalf("pieces at 60 %% = %d, want 2", n)
	}
}

func TestReliefPiecesAreOneWhenTheFactsDoNotSay(t *testing.T) {
	now := time.Now()
	for name, m := range map[string]MachineFacts{
		"no cpu":     {Running: 4, AppliedRate: &AppliedRate{PerSecond: 3000, AsOf: now}},
		"no rate":    {Running: 4, HostCPUPct: 100, HostCPUOK: true},
		"stale rate": {Running: 4, HostCPUPct: 100, HostCPUOK: true, AppliedRate: &AppliedRate{PerSecond: 3000, AsOf: now.Add(-time.Minute)}},
		"cool":       {Running: 4, HostCPUPct: 40, HostCPUOK: true, AppliedRate: &AppliedRate{PerSecond: 3000, AsOf: now}},
	} {
		if n := ReliefPieces(m, 0.5, 300, now); n != 1 {
			t.Errorf("%s: pieces = %d, want 1", name, n)
		}
	}
	if n := ReliefPieces(MachineFacts{Running: 4, CPUPct: 100, CPUOK: true, AppliedRate: &AppliedRate{PerSecond: 3000, AsOf: now}}, 0.5, 300, now); n != 4 {
		t.Errorf("summed vnode CPU stands in for the host's: pieces = %d, want 4", n)
	}
}
