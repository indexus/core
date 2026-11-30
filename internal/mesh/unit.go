package mesh

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/metrics"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// A cold fold moves its rights unit by unit (UNIT-1). A unit is an address
// prefix carved from a right, sized like a grain (GRAIN-1): its content fits
// a byte budget that follows how long the last units stayed frozen.
//
//	carve     BeginCausalUnit: the rest of the right stays writable here
//	admit     the survivor's ticket
//	copy      the zones go to the survivor's spool while they are written
//	freeze    the unit refuses writes
//	seal      what changed since the copy is sent again, then the cession
//	          takes the digest and leaves this disk
//	install   the survivor checks the digest, writes the rows and takes the
//	          right in one commit
//	complete  the writes that waited go to the survivor
//
// The copy of the next unit overlaps the cutover of the current one. One
// unit is frozen at a time. The source keeps a frozen unit until the
// survivor answers its install, so a survivor that lost its spool is sent
// the unit again: nothing of the copy is durable there, and nothing has to be.
const (
	KindUnitCopy    = "unit-copy"
	KindUnitInstall = "unit-install"
)

// unitInstallWait bounds the calls of one install. A unit that waits longer
// stays frozen and is resumed by the next pass of its fold.
const unitInstallWait = 10 * time.Second

// unitSpoolBytes bounds what a survivor keeps of units not installed yet.
// Beyond it the spools of other units are dropped: their sources send again.
const unitSpoolBytes = 64 << 20

// unitCopy is what the survivor holds of a unit, as its source knows it: the
// seal of each zone it sent.
type unitCopy map[tree.ZoneKey]storage.ZoneSeal

// copiedUnit is a unit carved, admitted and copied, waiting for its cutover.
type copiedUnit struct {
	offer   storage.CausalTransfer
	copied  unitCopy
	heldKiB int
	release func() // the gate of its right
}

// unitBudget starts at its minimum and doubles while a full unit stays frozen
// for less than half the goal. Started at 1 MiB, the first units of the folds
// of 2026-11-30 on AWS froze for 591 ms at the median and 2.15 s at most.
func (s *Service) unitBudget() *adaptiveUnit {
	s.unitOnce.Do(func() {
		s.unit = &adaptiveUnit{size: grainMinKiB, minSize: grainMinKiB, maxSize: grainMaxKiB, goal: grainFreezeGoal}
	})
	return s.unit
}

// drainUnits hands every right of the drain to the survivor. It reports
// false when heat or a change to the pair calls the fold off between two
// units. A carved unit is completed even then.
func (s *Service) drainUnits(ctx context.Context, work *storage.ColdDrain, proposal *ColdProposal, dirty bool) (drained bool, err error) {
	if err = s.finishBegun(ctx); err != nil {
		return false, err
	}
	// The fold counts as one open handoff from its first unit to its end, so
	// an observer sees it move between two units and between two passes.
	metrics.HandoffQueued(work.Operation, work.Target.Host, false)
	defer func() { metrics.HandoffEnded(work.Operation, err == nil) }()
	began := time.Now()
	// A pass of the fold has a deadline. It stops the carving of new units;
	// a unit already copied is cut over all the same, so that none stays
	// frozen until the next pass.
	cutting := context.WithoutCancel(ctx)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ready := make(chan copiedUnit, 1) // one unit copied ahead of the cutover
	var stopped bool
	var copyErr error
	go func() {
		defer close(ready)
		stopped, copyErr = s.copyUnits(ctx, work, proposal, dirty, ready)
	}()
	// The rows a unit ceded are dropped behind the cutover, not in its way.
	ceded := make(chan causal.TransferID, 64)
	collected := make(chan error, 1)
	go func() {
		var failed error
		for id := range ceded {
			failed = errors.Join(failed, s.Store.CollectTransferred(id))
		}
		collected <- failed
	}()
	var units, zones int
	var longest time.Duration
	for unit := range ready {
		if err == nil {
			var held time.Duration
			if held, err = s.cutUnit(cutting, unit.offer, unit.copied, unit.heldKiB); err != nil {
				cancel() // the copier stops; what it queued is only released
			} else {
				units, zones, longest = units+1, zones+len(unit.copied), max(longest, held)
				ceded <- unit.offer.Cession.ID
			}
		}
		unit.release()
	}
	close(ceded)
	err = errors.Join(err, copyErr, <-collected)
	slog.Info("cold fold drained", "op", work.Operation, "units", units, "zones", zones,
		"elapsed", time.Since(began).Round(time.Millisecond), "frozen_max", longest.Round(time.Millisecond), "stopped", stopped, "err", err)
	if err != nil {
		return false, err
	}
	return !stopped, nil
}

// moveUnit takes a unit to its end and drops what it ceded: the whole of a
// unit outside a running fold, as a resumed one.
func (s *Service) moveUnit(ctx context.Context, offer storage.CausalTransfer) error {
	if _, err := s.cutUnit(ctx, offer, nil, 0); err != nil {
		return err
	}
	return s.Store.CollectTransferred(offer.Cession.ID)
}

// finishBegun completes the transfers this disk began as a source before a
// restart or a failed pass: each one resumes from its durable phase.
func (s *Service) finishBegun(ctx context.Context) error {
	state, err := s.Store.CausalState()
	if err != nil {
		return err
	}
	for id, tr := range state.Transfers {
		if c := tr.Cession; c.Source.Owner == s.Self.Owner {
			if err := s.pursueTransfer(ctx, id, c); err != nil {
				return err
			}
		}
	}
	return nil
}

// copyUnits carves, admits and copies unit after unit, each sent to ready
// with the gate of its right held. The deepest piece goes first, and within
// a piece the deepest right (Store.DeepestRight), so the survivor can merge
// what it receives: the pieces a fold called off left behind are the
// remainders of its walk, and the next fold continues it. It reports stopped
// when the fold is called off.
func (s *Service) copyUnits(ctx context.Context, work *storage.ColdDrain, proposal *ColdProposal, dirty bool, ready chan<- copiedUnit) (stopped bool, err error) {
	pieces := slices.Clone(work.Pieces)
	slices.SortStableFunc(pieces, func(a, b storage.ColdPiece) int { return b.Region.Fixed() - a.Region.Fixed() })
	for _, piece := range pieces {
		for {
			right, found, err := s.Store.DeepestRight(piece.Region)
			if err != nil {
				return false, err
			}
			if !found {
				break
			}
			// Heat is asked before each unit; once the last one is carved
			// nothing is left to call off.
			snapshot, err := s.Store.CausalRouting()
			if err != nil {
				return false, err
			}
			if dirty, err = s.coldDirty(ctx, snapshot, work, proposal, dirty); err != nil || dirty {
				return dirty, err
			}
			unit, err := s.copyNextUnit(ctx, right, work.Target)
			if err != nil {
				return false, err
			}
			select {
			case ready <- unit:
			case <-ctx.Done():
				unit.release()
				return false, ctx.Err()
			}
		}
	}
	return false, nil
}

// copyNextUnit carves the next unit of right and copies it to target.
func (s *Service) copyNextUnit(ctx context.Context, right causal.Right, target causal.Endpoint) (unit copiedUnit, err error) {
	region, held, err := s.Store.HandoffGrainBytes(ctx, right.Region, 1<<30, int64(s.unitBudget().Current())<<10)
	if err != nil {
		return unit, err
	}
	offer, err := s.Store.BeginCausalUnit(right.ID, target, region)
	if err != nil {
		return unit, err
	}
	release, err := s.handoffRights.acquire(ctx, offer.Cession.Input.ID)
	if err != nil {
		return unit, err
	}
	unit = copiedUnit{heldKiB: int(held >> 10), release: release}
	if unit.offer, unit.copied, err = s.copyUnit(ctx, offer); err != nil {
		release()
		err = s.endUnit(offer.Cession.ID, offer.Cession, err)
	}
	return unit, err
}

// copyUnit admits a unit that is not frozen yet and copies it whole, under a
// copy slot of the host (HOST-COPY-1). A survivor that closed or has no room
// ends the unit: its region stays a right of this disk.
func (s *Service) copyUnit(ctx context.Context, offer storage.CausalTransfer) (_ storage.CausalTransfer, copied unitCopy, err error) {
	id := offer.Cession.ID
	metrics.HandoffQueued(id.String(), offer.Cession.Target.Host, false)
	slot, err := s.unitSlot(ctx, id)
	if err != nil {
		return offer, nil, err
	}
	defer slot()
	if offer, err = s.admitTransfer(ctx, offer); err == nil {
		copied = unitCopy{}
		err = s.sendUnitZones(ctx, offer, nil, copied, true)
	}
	if errors.Is(err, storage.ErrReceiverClosed) || errors.Is(err, storage.ErrDataCapacity) {
		if s.Store.AbortCausal(id) == nil && s.finishCancellation(ctx, offer.Cession) == nil {
			err = fmt.Errorf("%w: %w", storage.ErrConflict, err)
		}
	}
	return offer, copied, err
}

// unitSlot waits for a copy slot of the host, as long as it takes: a unit
// that is not frozen holds nothing another transfer waits for.
func (s *Service) unitSlot(ctx context.Context, id causal.TransferID) (func(), error) {
	for {
		release, err := s.jobs.copies.reserve(ctx, id.String(), copySlotWait, true)
		if err == nil || ctx.Err() != nil || !errors.Is(err, storage.ErrNotReady) {
			return release, err
		}
	}
}

// sendUnitZones sends zones of a unit (nil: all of them) to the survivor's
// spool, in requests of at most transferLotBytes, and notes their seals in
// copied. reset empties the spool first. The copy is paced like a warm lot
// when it may wait: before the freeze.
func (s *Service) sendUnitZones(ctx context.Context, offer storage.CausalTransfer, zones []tree.ZoneKey, copied unitCopy, warm bool) (err error) {
	c := offer.Cession
	reset := zones == nil
	if reset {
		clear(copied)
		if zones, err = s.Store.UnitZones(ctx, c.Region); err != nil {
			return err
		}
	}
	for first := true; first && reset || len(zones) > 0; first = false {
		lotCtx := s.jobs.copies.traceWarmLot(ctx, !warm)
		began := time.Now()
		part := wireTransfer(offer)
		if len(zones) > 0 {
			if part.Snapshots, err = s.Store.Snapshots(lotCtx, zones, transferLotBytes); err != nil {
				return err
			}
			if len(part.Snapshots) == 0 {
				return storage.ErrNotReady
			}
		}
		if _, err = s.endpointCall(lotCtx, c.Target, Request{Kind: KindUnitCopy, Operation: c.ID, Transfer: &part, UnitReset: first && reset}); err != nil {
			return err
		}
		for _, snap := range part.Snapshots {
			if copied[snap.Zone], err = snap.Seal(); err != nil {
				return err
			}
		}
		zones = zones[len(part.Snapshots):]
		if err = s.jobs.copies.pace(lotCtx, c.ID.String(), time.Since(began), !warm); err != nil {
			return err
		}
	}
	return nil
}

// cutUnit takes a unit from its durable phase to its completion: freeze,
// seal, install, complete. copied is what the survivor already holds; nil
// when nobody knows (a resumed unit), and the unit is then sent whole.
// heldKiB is what the unit held when it was carved, 0 when unknown. It
// returns how long the unit had no writer.
func (s *Service) cutUnit(ctx context.Context, offer storage.CausalTransfer, copied unitCopy, heldKiB int) (held time.Duration, err error) {
	c := offer.Cession
	id := c.ID
	metrics.HandoffQueued(id.String(), c.Target.Host, false)
	defer func() { err = s.endUnit(id, c, err) }()
	switch offer.Phase {
	case causal.TransferCancelled:
		return 0, s.finishCancellation(ctx, c)
	case causal.TransferInstalled:
		return 0, nil
	}
	metrics.HandoffStarted(id.String(), c.Target.Host)
	if copied == nil && offer.Phase < causal.TransferSealed {
		// Not frozen yet: copy while the unit is still written.
		if offer, copied, err = s.copyUnit(ctx, offer); err != nil {
			return 0, err
		}
	}
	waiters := s.beginRegionCutover(id, c.Region)
	var once sync.Once
	release := func() { once.Do(func() { s.endRegionCutover(id, waiters) }) }
	defer release()
	frozen := time.Now()
	if offer.Phase < causal.TransferSealed {
		metrics.HandoffPhase(id.String(), "fence-region")
		if offer, err = s.Store.ForceFreezeRegion(id); err != nil {
			return 0, fmt.Errorf("freeze-unit: %w", err)
		}
	}
	if copied == nil {
		copied = unitCopy{}
		if err = s.sendUnitZones(ctx, offer, nil, copied, false); err != nil {
			return 0, fmt.Errorf("copy-unit: %w", err)
		}
	}
	fenced := time.Now()
	if c, err = s.sealUnit(ctx, offer, copied); err != nil {
		return 0, err
	}
	sealed := time.Now()
	metrics.HandoffPhase(id.String(), "install-region")
	install := Request{Kind: KindUnitInstall, Cession: &c}
	_, err = s.retryInstall(ctx, c.Target, install, unitInstallWait)
	if errors.Is(err, storage.ErrSequence) {
		// The survivor does not hold what the seal names: send it all again.
		if err = s.sendUnitZones(ctx, offer, nil, copied, false); err == nil {
			_, err = s.retryInstall(ctx, c.Target, install, unitInstallWait)
		}
	}
	if err != nil {
		return 0, fmt.Errorf("install-unit: %w", err)
	}
	// The survivor writes the unit now: waiting writers go to it without
	// waiting for this disk's own bookkeeping.
	release()
	held = time.Since(frozen)
	slog.Debug("unit cut over", "operation", id, "zones", len(copied), "freeze", fenced.Sub(frozen).Round(time.Millisecond),
		"seal", sealed.Sub(fenced).Round(time.Millisecond), "install", time.Since(sealed).Round(time.Millisecond))
	metrics.Handoffs.CutoverCall.Observe(held)
	metrics.HandoffInstalled(id.String(), len(copied))
	if heldKiB > 0 {
		budget := s.unitBudget()
		if n := budget.Current(); heldKiB*2 >= n {
			heldKiB = n // a unit cut short by its right says nothing of a larger budget
		}
		budget.Observe(heldKiB, held)
	}
	metrics.HandoffPhase(id.String(), "complete-region")
	if err = s.Store.CompleteCausal(id); err != nil {
		return held, err
	}
	metrics.Handoffs.Given.Add(1)
	s.membershipTransport().schedule(c.Target.Host, s.membershipSend)
	return held, nil
}

// sealUnit sends again what changed since the copy until the frozen unit
// and the survivor's spool are the same, then seals. A frozen unit changes
// no more: the second pass can only repeat a zone the first one lost.
func (s *Service) sealUnit(ctx context.Context, offer storage.CausalTransfer, copied unitCopy) (c causal.Cession, err error) {
	id := offer.Cession.ID
	for range 3 {
		metrics.HandoffPhase(id.String(), "seal-region")
		var stale []tree.ZoneKey
		if c, stale, err = s.Store.SealUnit(ctx, id, copied); err != nil {
			return c, fmt.Errorf("seal-unit: %w", err)
		}
		if len(stale) == 0 {
			return c, nil
		}
		if err = s.sendUnitZones(ctx, offer, stale, copied, false); err != nil {
			return c, fmt.Errorf("copy-unit: %w", err)
		}
	}
	return c, fmt.Errorf("seal-unit: %w: the frozen unit kept changing", storage.ErrNotReady)
}

// endUnit closes one run of a unit, as endHandoff does for a handoff.
func (s *Service) endUnit(id causal.TransferID, c causal.Cession, err error) error {
	done := false
	if latest, e := s.Store.CausalRouting(); e == nil {
		phase, exists := latest.TransferPhase(id)
		done = !exists || phase == causal.TransferInstalled
	}
	if err != nil {
		slog.Warn("unit interrupted", "operation", id, "target", c.Target.Host, "err", err)
	}
	metrics.HandoffEnded(id.String(), done)
	return err
}

// unitSpools is what this disk received of units it has not installed yet,
// each zone sealed and decoded on arrival. It is memory only: a restart
// empties it and the sources send again.
type unitSpools struct {
	mu    sync.Mutex
	units map[causal.TransferID]map[tree.ZoneKey]spooledZone
	bytes map[causal.TransferID]int
	total int
}

type spooledZone struct {
	zone  storage.UnitZone
	bytes int
}

// add puts zones in the spool of id, emptied first when reset. A zone sent
// again replaces what was held of it.
func (u *unitSpools) add(id causal.TransferID, zones []spooledZone, reset bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if reset {
		u.dropLocked(id)
	}
	if u.units == nil {
		u.units, u.bytes = map[causal.TransferID]map[tree.ZoneKey]spooledZone{}, map[causal.TransferID]int{}
	}
	if u.units[id] == nil {
		u.units[id] = map[tree.ZoneKey]spooledZone{}
	}
	for _, z := range zones {
		size := z.bytes - u.units[id][z.zone.Zone()].bytes
		u.units[id][z.zone.Zone()] = z
		u.bytes[id] += size
		u.total += size
	}
	if u.total > unitSpoolBytes {
		for other := range u.units {
			if other != id {
				u.dropLocked(other)
			}
		}
	}
}

func (u *unitSpools) content(id causal.TransferID) []storage.UnitZone {
	u.mu.Lock()
	defer u.mu.Unlock()
	out := make([]storage.UnitZone, 0, len(u.units[id]))
	for _, z := range u.units[id] {
		out = append(out, z.zone)
	}
	return out
}

func (u *unitSpools) drop(id causal.TransferID) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.dropLocked(id)
}

// reset empties every spool, as a restart does.
func (u *unitSpools) reset() {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.units, u.bytes, u.total = nil, nil, 0
}

func (u *unitSpools) dropLocked(id causal.TransferID) {
	u.total -= u.bytes[id]
	delete(u.units, id)
	delete(u.bytes, id)
}

// snapshotBytes is about what a spooled snapshot holds in memory.
func snapshotBytes(snap storage.Snapshot) int {
	size := 0
	for _, r := range snap.Records {
		size += len(r.Payload) + len(r.ID) + 8*len(r.Metrics) + 96
	}
	return size + 96*len(snap.Requests)
}

// handleUnitCopy seals and spools zones of a unit this disk admitted and has
// not installed. Anything else is ignored: its install answers for it.
func (s *Service) handleUnitCopy(r Request) error {
	routing, err := s.Store.CausalRouting()
	if err != nil {
		return err
	}
	if phase, known := routing.TransferPhase(r.Operation); !known || phase >= causal.TransferInstalled {
		return nil
	}
	zones := make([]spooledZone, len(r.Transfer.Snapshots))
	for i, snap := range r.Transfer.Snapshots {
		if zones[i].zone, err = storage.PrepareUnitZone(snap); err != nil {
			return err
		}
		zones[i].bytes = snapshotBytes(snap)
	}
	s.units.add(r.Operation, zones, r.UnitReset)
	return nil
}

// handleUnitInstall installs the spooled unit in one commit, then forgets
// the transfer. A spool that is not the sealed content is dropped: the
// source sends the unit again.
func (s *Service) handleUnitInstall(r Request) error {
	c := *r.Cession
	err := s.Store.InstallUnit(c, s.units.content(c.ID))
	if err == nil || errors.Is(err, storage.ErrSequence) {
		s.units.drop(c.ID)
	}
	if err != nil {
		return err
	}
	metrics.Handoffs.Taken.Add(1)
	if err = s.activateInstalled(c.Source, c.Target); err != nil {
		return err
	}
	return s.Store.CollectTransferred(c.ID)
}
