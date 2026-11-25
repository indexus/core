package mesh

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/metrics"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// A granular handoff copies and flips authority in small units (FLIP-UNIT):
//
//   - Units adapt from 16 to 2048 zones of one depth, neighbours in
//     collection and location order, further bounded by transferLotBytes
//     (1 MiB, or one zone up to 8 MiB) before fencing. Only its zones have no writer while it flips.
//   - Deeper zones flip first, so a parent flips after every child of the
//     operation (ZONE-2).
//   - Within a depth, already-frozen zones finish first on retry, then the
//     most written units go first (Service.Heat): the donor sheds write load
//     from the first lots on, before the rest of the region is even copied.
//
// Each zone keeps its own durable state: a handoff cut anywhere resumes from
// the zones not yet transferred, whatever units they were in.
//
// Service.FlipUnitZones and FlipUnitsInFlight override the defaults.
const (
	flipUnitZones     = 64
	flipUnitMinZones  = 16
	flipUnitMaxZones  = 2048
	flipUnitHoldGoal  = 150 * time.Millisecond
	flipUnitsInFlight = 1
	// cutoverWaitLimit bounds how long a write hitting ErrFrozen waits for an
	// active local flipUnit to finish before falling back to 503.
	cutoverWaitLimit = 500 * time.Millisecond
)

func (s *Service) beginCutover(keys []tree.ZoneKey) chan struct{} {
	done := make(chan struct{})
	s.cutoverMu.Lock()
	if s.cutovers == nil {
		s.cutovers = make(map[tree.Key]chan struct{}, len(keys))
	}
	for _, z := range keys {
		s.cutovers[z.Key()] = done
	}
	s.cutoverMu.Unlock()
	return done
}

func (s *Service) endCutover(keys []tree.ZoneKey, done chan struct{}) {
	s.cutoverMu.Lock()
	for _, z := range keys {
		k := z.Key()
		if s.cutovers[k] == done {
			delete(s.cutovers, k)
		}
	}
	s.cutoverMu.Unlock()
	close(done)
}

type regionCutover struct {
	region tree.Region
	done   chan struct{}
}

func (s *Service) beginRegionCutover(id causal.TransferID, region tree.Region) chan struct{} {
	done := make(chan struct{})
	s.cutoverMu.Lock()
	defer s.cutoverMu.Unlock()
	if s.regionCutovers == nil {
		s.regionCutovers = map[causal.TransferID]regionCutover{}
	}
	s.regionCutovers[id] = regionCutover{region: region, done: done}
	return done
}
func (s *Service) endRegionCutover(id causal.TransferID, done chan struct{}) {
	s.cutoverMu.Lock()
	if current, exists := s.regionCutovers[id]; exists && current.done == done {
		delete(s.regionCutovers, id)
	}
	s.cutoverMu.Unlock()
	close(done)
}

func (s *Service) waitCutover(ctx context.Context, z tree.ZoneKey) bool {
	s.cutoverMu.Lock()
	done := s.cutovers[z.Key()]
	if done == nil {
		for _, scope := range s.regionCutovers {
			if scope.region.Contains(z.ID) {
				done = scope.done
				break
			}
		}
	}
	s.cutoverMu.Unlock()
	if done == nil {
		return false
	}
	timer := time.NewTimer(cutoverWaitLimit)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	case <-ctx.Done():
		return false
	}
}

// adaptiveUnit adjusts zones per flip lot around flipUnitHoldGoal using a 2x
// hysteresis deadband ([goal/2, goal*2]) so fast disks ramp up to 2048 zones
// while loaded disks shrink smoothly without oscillation.
type adaptiveUnit struct {
	mu      sync.Mutex
	size    int
	minSize int
	maxSize int
	goal    time.Duration
	fixed   bool
}

func newAdaptiveUnit(override int) *adaptiveUnit {
	if override > 0 {
		return &adaptiveUnit{size: override, minSize: override, maxSize: override, fixed: true}
	}
	return &adaptiveUnit{
		size:    flipUnitZones,
		minSize: flipUnitMinZones,
		maxSize: flipUnitMaxZones,
		goal:    flipUnitHoldGoal,
	}
}

func (a *adaptiveUnit) Current() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.size
}

func (a *adaptiveUnit) Observe(zones int, held time.Duration) {
	if a == nil || a.fixed || held <= 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	switch {
	case held < a.goal/2 && zones >= a.size && a.size < a.maxSize:
		a.size = min(a.maxSize, a.size*2)
	case held > a.goal*2 && a.size > a.minSize:
		a.size = max(a.minSize, a.size/2)
	}
}

// zoneDepth is how deep z is in its collection: 0 for the root.
func zoneDepth(z tree.ZoneKey) int {
	if z.Location == "" || z.Location == tree.BASE64.Root() {
		return 0
	}
	return len(z.Location)
}

// flipUnits orders zones bottom-up: levels deepest first, each a list of
// bounded units sorted by descending write heat (stable on location order).
func flipUnits(zones []tree.ZoneKey, heat func(tree.Key) int64, size int) [][][]tree.ZoneKey {
	if size < 1 {
		size = 1
	}
	sorted := append([]tree.ZoneKey(nil), zones...)
	sort.Slice(sorted, func(i, j int) bool {
		a, b := sorted[i], sorted[j]
		if da, db := zoneDepth(a), zoneDepth(b); da != db {
			return da > db
		}
		return a.Compare(b) < 0
	})
	var levels [][][]tree.ZoneKey
	for start := 0; start < len(sorted); {
		depth := zoneDepth(sorted[start])
		var units [][]tree.ZoneKey
		for start < len(sorted) && zoneDepth(sorted[start]) == depth {
			end := start + 1
			for end < len(sorted) && end-start < size && zoneDepth(sorted[end]) == depth {
				end++
			}
			units = append(units, sorted[start:end])
			start = end
		}
		if heat != nil {
			warmth := make([]int64, len(units))
			order := make([]int, len(units))
			for i, unit := range units {
				order[i] = i
				for _, z := range unit {
					warmth[i] += heat(z.Key())
				}
			}
			sort.SliceStable(order, func(i, j int) bool { return warmth[order[i]] > warmth[order[j]] })
			byHeat := make([][]tree.ZoneKey, len(units))
			for i, from := range order {
				byHeat[i] = units[from]
			}
			units = byHeat
		}
		levels = append(levels, units)
	}
	return levels
}

// flipUnit copies and flips one unit in byte-bounded lots: warm copy and delta
// catch-up while writable, then freeze, last delta, seal certification, emit
// and install. Each lot's no-writer window is recorded on progress.
func (s *Service) flipUnit(ctx context.Context, transfer storage.CausalTransfer, unit []tree.ZoneKey, known *flipKnown, progress *transferProgress, sizer *adaptiveUnit) error {
	for start := 0; start < len(unit); {
		local := known.ofKeys(unit[start:])
		metrics.HandoffPhase(transfer.Cession.ID.String(), "warm-copy")
		keys, err := s.copyLot(ctx, transfer, unit[start:], local)
		known.merge(local)
		if err != nil {
			return fmt.Errorf("warm-lot: %w", err)
		}
		if len(keys) == 0 {
			return nil
		}
		held, err := s.cutoverLot(ctx, transfer, keys, local, known, progress)
		progress.held(held)
		sizer.Observe(len(keys), held)
		if err != nil {
			return err
		}
		start += len(keys)
	}
	return nil
}

// cutoverLot freezes, stages, emits, installs, and acknowledges one lot under
// a single deferred cutover barrier so every exit path (including panics)
// releases waiting writers.
func (s *Service) cutoverLot(ctx context.Context, transfer storage.CausalTransfer, keys []tree.ZoneKey, local map[string]uint64, known *flipKnown, progress *transferProgress) (held time.Duration, err error) {
	operation := transfer.Cession.ID
	target := transfer.Cession.Target
	began := time.Now()
	mark := began
	cutoverDone := s.beginCutover(keys)
	phase := "freeze"
	setPhase := func(next string) { phase = next; metrics.HandoffPhase(operation.String(), next) }
	setPhase(phase)
	defer func() {
		held = time.Since(began)
		s.endCutover(keys, cutoverDone) // release writers before diagnostics
		if err != nil {
			metrics.Handoffs.CutoverFailed.Observe(held)
		} else {
			metrics.Handoffs.CutoverCall.Observe(held)
		}
		if held >= time.Second || err != nil {
			slog.Warn("zone cutover delayed", "operation", operation, "target", target.Host,
				"zones", len(keys), "phase", phase, "elapsed", held, "error", err)
		}
	}()

	snaps, err := s.Store.FreezeZones(operation, keys)
	fencedAt := time.Now()
	mark = progress.add("freeze", mark, 0)
	if err != nil {
		return 0, fmt.Errorf("freeze-unit: %w", err)
	}
	part := wireTransfer(transfer)
	part.Snapshots = snaps
	setPhase("mirror")
	err = s.mirrorOffer(ctx, part, local)
	known.merge(local)
	mark = progress.add("mirror", mark, 0)
	if err != nil {
		return 0, fmt.Errorf("mirror-unit: %w", err)
	}
	setPhase("seal")
	seals := make([]storage.ZoneSeal, len(snaps))
	for i, snap := range snaps {
		if seals[i], err = snap.Seal(); err != nil {
			return 0, err
		}
	}
	setPhase("stage")
	_, err = s.endpointCall(ctx, target, Request{Kind: "stage-zone", Operation: operation, Owner: s.Self, Seals: seals})
	if errors.Is(err, storage.ErrSequence) {
		// The receiver's mirror does not match the frozen seal: send the
		// frozen snapshot itself, which the receiver stages and verifies
		// against the same seal. Seal verification is never weakened.
		_, err = s.endpointCall(ctx, target, Request{Kind: "stage-zone", Operation: operation, Transfer: &part})
	}
	mark = progress.add("stage", mark, 0)
	if err != nil {
		return 0, fmt.Errorf("stage-unit: %w", err)
	}
	setPhase("emit")
	zts, err := s.Store.EmitZoneTransfers(operation, keys)
	mark = progress.add("emit", mark, 0)
	if err != nil {
		return 0, fmt.Errorf("emit-unit: %w", err)
	}
	install := Request{Kind: "install-zone", Operation: operation, ZoneTransfers: zts}
	setPhase("install")
	_, err = s.endpointCall(ctx, target, install)
	held = time.Since(began)
	if err == nil {
		metrics.Handoffs.FreezeReturnToInstallACK.Observe(time.Since(fencedAt))
		slog.Debug("zone cutover", "operation", operation, "zones", len(keys),
			"freeze_call_us", fencedAt.Sub(began).Microseconds(),
			"fence_to_install_ack_us", time.Since(fencedAt).Microseconds())
		setPhase("ack")
		err = s.Store.AckZoneInstalls(operation, keys)
		if err == nil {
			s.membershipTransport().schedule(target.Host, s.membershipSend)
		}
	}
	installed := 0
	if err == nil {
		installed = len(keys)
	}
	progress.add("install", mark, installed)
	if err != nil {
		return 0, fmt.Errorf("install-unit: %w", err)
	}
	return held, nil
}

// flipLevel flips the units of one depth, FlipUnitsInFlight at a time. When
// sizer is adaptive (FlipUnitZones == 0), lot sizes grow/shrink smoothly from
// observed cutover latency while keeping the hottest-first zone order.
func (s *Service) flipLevel(ctx context.Context, transfer storage.CausalTransfer, units [][]tree.ZoneKey, known *flipKnown, progress *transferProgress, sizer *adaptiveUnit) error {
	flight := s.FlipUnitsInFlight
	if flight < 1 {
		flight = flipUnitsInFlight
	}
	if flight == 1 {
		if sizer != nil && !sizer.fixed {
			total := 0
			for _, u := range units {
				total += len(u)
			}
			ordered := make([]tree.ZoneKey, 0, total)
			for _, u := range units {
				ordered = append(ordered, u...)
			}
			for pos := 0; pos < len(ordered); {
				if err := ctx.Err(); err != nil {
					return err
				}
				n := min(sizer.Current(), len(ordered)-pos)
				if err := s.flipUnit(ctx, transfer, ordered[pos:pos+n], known, progress, sizer); err != nil {
					return err
				}
				pos += n
			}
			return nil
		}
		for _, unit := range units {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := s.flipUnit(ctx, transfer, unit, known, progress, sizer); err != nil {
				return err
			}
		}
		return nil
	}
	var wait sync.WaitGroup
	var mu sync.Mutex
	var failed error
	slots := make(chan struct{}, flight)
	for _, unit := range units {
		slots <- struct{}{}
		mu.Lock()
		stop := failed != nil
		mu.Unlock()
		if stop || ctx.Err() != nil {
			<-slots
			break
		}
		wait.Add(1)
		go func(unit []tree.ZoneKey) {
			defer wait.Done()
			defer func() { <-slots }()
			if err := s.flipUnit(ctx, transfer, unit, known, progress, sizer); err != nil {
				mu.Lock()
				if failed == nil {
					failed = err
				}
				mu.Unlock()
			}
		}(unit)
	}
	wait.Wait()
	if failed != nil {
		return failed
	}
	return ctx.Err()
}

// flipKnown shares the receiver's progress per zone between the units of a
// level: each unit works on the entries of its own zones.
type flipKnown struct {
	mu    sync.Mutex
	known map[string]uint64
}

func (k *flipKnown) ofKeys(keys []tree.ZoneKey) map[string]uint64 {
	k.mu.Lock()
	defer k.mu.Unlock()
	local := make(map[string]uint64, len(keys))
	for _, z := range keys {
		key := zoneKeyOf(z)
		if after, ok := k.known[key]; ok {
			local[key] = after
		}
	}
	return local
}

func (k *flipKnown) merge(local map[string]uint64) {
	k.mu.Lock()
	defer k.mu.Unlock()
	for zone, after := range local {
		k.known[zone] = after
	}
}
