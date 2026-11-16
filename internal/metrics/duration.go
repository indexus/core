package metrics

import (
	"sync/atomic"
	"time"
)

// Duration records a fixed storage stage without a lock on the hot path.
// Snapshot counters are cumulative; subtract snapshots to isolate a load step.
type Duration struct {
	Histogram
	nanos, maximum atomic.Int64
}

type DurationSnapshot struct {
	Log2     []int64 `json:"us_log2"`
	Nanos    int64   `json:"nanos"`
	MaxNanos int64   `json:"max_nanos"`
}

func (d *Duration) Observe(t time.Duration) {
	d.Histogram.Observe(t)
	d.nanos.Add(int64(t))
	for old := d.maximum.Load(); int64(t) > old; old = d.maximum.Load() {
		if d.maximum.CompareAndSwap(old, int64(t)) {
			break
		}
	}
}
func (d *Duration) Snapshot() DurationSnapshot {
	return DurationSnapshot{Log2: d.snapshot(), Nanos: d.nanos.Load(), MaxNanos: d.maximum.Load()}
}
