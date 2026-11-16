package zonelog

import "github.com/indexus/go-indexus-core/internal/metrics"

type timings struct {
	lock, memtable, syncLock, flush, merge, publish metrics.Duration
}

// Timings separates foreground waits from background work. Background times
// overlap foreground times and must not be added to them.
func (s *Store) Timings() map[string]metrics.DurationSnapshot {
	return map[string]metrics.DurationSnapshot{
		"zonelog_lock":  s.timing.lock.Snapshot(),
		"memtable_full": s.timing.memtable.Snapshot(),
		"sync_lock":     s.timing.syncLock.Snapshot(),
		"flush":         s.timing.flush.Snapshot(),
		"merge":         s.timing.merge.Snapshot(),
		"publish":       s.timing.publish.Snapshot(),
	}
}
