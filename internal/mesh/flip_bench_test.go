package mesh

import (
	"context"
	"sync"
	"testing"
	"time"
)

// BenchmarkJoinFinalPhase joins a vnode that takes zones from one donor and
// reports the final phase: its length, and the longest time a unit of zones
// had no writer (hold_max in the "zone transfer progress" line). Run it with
// INDEXUS_BENCH_NO_USAGE_SCAN=1: in tests every transaction also rescans the
// store to check the usage count, which hides the cost of the handoff.
func BenchmarkJoinFinalPhase(b *testing.B) {
	for b.Loop() {
		b.StopTimer()
		net, _, target := streamFixture(b, 4096)
		var mu sync.Mutex
		var first, last time.Time
		installs := 0
		net.before = func(request Request) error {
			if request.Kind == "stage-zone" {
				mu.Lock()
				if first.IsZero() {
					first = time.Now()
				}
				mu.Unlock()
			}
			return nil
		}
		net.after = func(request Request) error {
			if request.Kind == "install-zone" {
				mu.Lock()
				last = time.Now()
				installs++
				mu.Unlock()
			}
			return nil
		}
		b.StartTimer()
		if err := target.Join(context.Background()); err != nil {
			b.Fatal(err)
		}
		b.ReportMetric(float64(last.Sub(first).Milliseconds()), "final_ms")
		b.ReportMetric(float64(installs), "units")
	}
}
