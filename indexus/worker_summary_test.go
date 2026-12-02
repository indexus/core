package indexus

import (
	"sync/atomic"
	"testing"
	"time"
)

// summaryJobs has a long maintenance period and a summary that a routing
// change can leave unconfirmed.
type summaryJobs struct {
	countingJobs
	confirmed atomic.Bool
}

func (*summaryJobs) Delay() time.Duration     { return time.Hour }
func (s *summaryJobs) SummaryConfirmed() bool { return s.confirmed.Load() }

// A summary left unconfirmed between two maintenance periods is updated
// within about summaryRecheck, not an hour later; a confirmed one waits.
func TestWorkerUpdatesAnUnconfirmedSummaryEarly(t *testing.T) {
	jobs := &summaryJobs{}
	jobs.confirmed.Store(true)
	w := NewWorker(jobs)
	w.StartSafe()
	defer w.Stop()
	eventually(t, "first update", func() bool { return jobs.update.Load() == 1 })
	time.Sleep(summaryRecheck + summaryRecheck/2)
	if n := jobs.update.Load(); n != 1 {
		t.Fatalf("a confirmed summary was updated %d times within its period", n)
	}
	jobs.confirmed.Store(false)
	eventually(t, "early update", func() bool { return jobs.update.Load() > 1 })
}
