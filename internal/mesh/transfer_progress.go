package mesh

import (
	"log/slog"
	"sync"
	"time"

	"github.com/indexus/go-indexus-core/internal/metrics"
	"github.com/indexus/go-indexus-core/internal/storage"
)

type transferProgress struct {
	mu        sync.Mutex
	operation string
	started   time.Time
	logged    time.Time
	zones     int
	items     int64
	batches   int
	steps     map[string]time.Duration
	slowest   map[string]time.Duration
	// hold is the longest local admission hold until the receiver ACK.
	// Keep the breakdown for that same lot, not unrelated maxima by phase.
	hold lotHold
}

type lotHold struct {
	zones                      int
	elapsed, beforeFence, call time.Duration
}

func (p *transferProgress) held(lot lotHold) {
	p.mu.Lock()
	if lot.elapsed > p.hold.elapsed {
		p.hold = lot
	}
	p.mu.Unlock()
}

func newTransferProgress(operation string) *transferProgress {
	now := time.Now()
	return &transferProgress{operation: operation, started: now, logged: now, steps: map[string]time.Duration{}, slowest: map[string]time.Duration{}}
}

// add charges the time since mark to step, counts the records and zones once installed, and
// returns the new mark.
func (p *transferProgress) add(step string, mark time.Time, installed []storage.Snapshot) time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	took := now.Sub(mark)
	p.steps[step] += took
	p.slowest[step] = max(p.slowest[step], took)
	if len(installed) > 0 {
		metrics.HandoffInstalled(p.operation, len(installed))
		p.zones += len(installed)
		for _, snapshot := range installed {
			p.items += int64(len(snapshot.Records))
		}
		p.batches++
	}
	if now.Sub(p.logged) >= 5*time.Second {
		p.logLocked(nil)
	}
	return now
}

func (p *transferProgress) log(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.logLocked(err)
}

func (p *transferProgress) logLocked(err error) {
	p.logged = time.Now()
	args := []any{"operation", p.operation, "zones", p.zones, "items", p.items, "units", p.batches, "elapsed", time.Since(p.started).Round(time.Millisecond), "hold_max", p.hold.elapsed.Round(time.Millisecond),
		"hold_zones", p.hold.zones, "hold_before_fence", p.hold.beforeFence.Round(time.Millisecond),
		"hold_after_fence", (p.hold.elapsed - p.hold.beforeFence).Round(time.Millisecond), "hold_lot_call", p.hold.call.Round(time.Millisecond)}
	for _, step := range []string{"state", "freeze", "mirror", "stage", "emit", "install", "ack"} {
		args = append(args, step, p.steps[step].Round(time.Millisecond), step+"_max", p.slowest[step].Round(time.Millisecond))
	}
	if err != nil {
		args = append(args, "err", err)
	}
	slog.Info("zone transfer progress", args...)
}

// wireTransfer is what a transfer request carries: the certificate (and the
// snapshots the caller sets), not the per-zone states. Receivers read only
// those; the states map, one entry per zone of the operation, was resent with
// every preload and stage-zone call: ≈6 GB per split on AWS (REM-87).
func wireTransfer(t storage.CausalTransfer) storage.CausalTransfer {
	t.Snapshots = nil
	return t
}
