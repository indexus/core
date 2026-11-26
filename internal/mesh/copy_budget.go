package mesh

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"syscall"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/metrics"
	"github.com/indexus/go-indexus-core/internal/storage"
)

// A CopyBudget bounds the transfers that copy at the same time on one host
// (HOST-COPY-1). The vnodes of a host are separate processes, so the budget
// is a directory they share: one file per slot, held with flock. A process
// that dies releases its slots with its file descriptors.
//
// Rules:
//
//   - A transfer holds at most one slot, named after it. A source and a
//     receiver of the same transfer on one host share that slot: the receiver
//     finds the name and takes nothing.
//   - Only the source waits, before anything of its grain is fenced, and at
//     most copySlotWait: then it copies without a slot and is counted. A
//     resumed grain that already fenced zones, and a receiver, never wait.
//   - Nobody holds a slot while waiting for another one, so two transfers
//     cannot wait for each other.
//   - Writes never look at the budget.
//
// A nil budget is off: every acquire succeeds at once.
type CopyBudget struct {
	dir   string
	slots int
}

// Variables only so tests can shrink them.
var (
	// copySlotWait bounds a source's wait for a slot. It is longer than a
	// grain usually lasts and shorter than handoffWait, so a joiner's request
	// still spans it.
	copySlotWait = 10 * time.Second
	copySlotPoll = 20 * time.Millisecond
)

// DefaultCopySlots is half the cores, at least one: a copy costs its source
// and its receiver about a core each, and the foreground keeps the rest.
func DefaultCopySlots() int { return max(1, runtime.NumCPU()/2) }

// NewCopyBudget opens the budget kept in dir, shared by every process given
// the same directory. An empty dir is no budget; slots under one is
// DefaultCopySlots.
func NewCopyBudget(dir string, slots int) (*CopyBudget, error) {
	if dir == "" {
		return nil, nil
	}
	if slots < 1 {
		slots = DefaultCopySlots()
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &CopyBudget{dir: dir, slots: slots}, nil
}

// SetCopyBudget gives the service its host's budget, before it serves.
func (s *Service) SetCopyBudget(b *CopyBudget) { s.jobs.copies = b }

// take tries every slot once. It returns the slot it locked, named after
// transfer, or shared when another holder already copies this transfer. A
// name left on a free slot is that of a holder that died: it is taken.
func (b *CopyBudget) take(transfer string) (held *os.File, shared bool) {
	for i := 0; i < b.slots; i++ {
		f, err := os.OpenFile(filepath.Join(b.dir, "slot-"+strconv.Itoa(i)), os.O_RDWR|os.O_CREATE, 0o644)
		if err != nil {
			continue
		}
		locked := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) == nil
		switch {
		case !locked && slotName(f) == transfer:
			f.Close()
			if held != nil {
				held.Close()
			}
			return nil, true
		case locked && held == nil:
			held = f
		default:
			f.Close() // a second free slot is given back
		}
	}
	if held == nil {
		return nil, false
	}
	if held.Truncate(0) != nil {
		held.Close()
		return nil, false
	}
	_, _ = held.WriteAt([]byte(transfer), 0)
	return held, false
}

func slotName(f *os.File) string {
	name, _ := io.ReadAll(io.LimitReader(io.NewSectionReader(f, 0, 256), 256))
	return string(name)
}

// acquire takes a slot for transfer, waiting at most wait, and returns its
// release. Without a slot after wait, or when ctx ends, the caller proceeds
// all the same and the release does nothing.
func (b *CopyBudget) acquire(ctx context.Context, transfer string, wait time.Duration) (release func()) {
	nothing := func() {}
	if b == nil {
		return nothing
	}
	deadline := time.Now().Add(wait)
	for waited := false; ; waited = true {
		held, shared := b.take(transfer)
		switch {
		case shared:
			metrics.Handoffs.CopySlotShared.Add(1)
			return nothing
		case held != nil:
			return func() { _ = held.Truncate(0); _ = held.Close() }
		case wait <= 0:
			metrics.Handoffs.CopySlotBusy.Add(1)
			return nothing
		case !waited:
			metrics.Handoffs.CopySlotWaits.Add(1)
		}
		if !time.Now().Before(deadline) {
			metrics.Handoffs.CopySlotTimeouts.Add(1)
			return nothing
		}
		select {
		case <-ctx.Done():
			return nothing
		case <-time.After(copySlotPoll):
		}
	}
}

// copySlot takes the host slot of an outgoing grain for as long as it
// copies. It waits only while nothing of the grain is fenced: a wait would
// otherwise lengthen a freeze.
func (s *Service) copySlot(ctx context.Context, offer storage.CausalTransfer) (release func()) {
	wait := copySlotWait
	if offer.Phase >= causal.TransferMoving {
		wait = 0
	}
	id := offer.Cession.ID.String()
	metrics.HandoffPhase(id, "copy-slot")
	return s.jobs.copies.acquire(ctx, id, wait)
}

// preload stages one page of an incoming transfer. It occupies a slot of the
// host when one is free, or shares its source's, and never waits: a page can
// arrive while its region is frozen.
func (s *Service) preload(ctx context.Context, transfer storage.CausalTransfer) (map[string]uint64, error) {
	defer s.jobs.copies.acquire(ctx, transfer.Cession.ID.String(), 0)()
	return s.Store.PreloadCausal(transfer)
}
