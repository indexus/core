package mesh

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// The final phase of a handoff moves authority in small units (FLIP-UNIT):
//
//   - A unit is a run of at most flipUnitZones zones of one depth,
//     neighbours in collection and location order: pieces of subtrees. Only
//     its zones are without a writer while it flips, for the time of one unit.
//   - Deeper zones flip first, so a parent flips after every child of the
//     operation (ZONE-2). Units of one depth hold no ancestor of each other
//     and flip side by side, flipUnitsInFlight at a time.
//   - Within a depth the most written units go first: the donor sheds its
//     write load from the first units on, not at the end of the transfer.
//
// Each zone keeps its own durable state, as before: a handoff cut anywhere
// resumes from the zones not yet transferred, whatever units they were in.
//
// Service.FlipUnitZones and FlipUnitsInFlight override the defaults.
const (
	flipUnitZones     = 64
	flipUnitsInFlight = 2
)

// zoneDepth is how deep z is in its collection: 0 for the root.
func zoneDepth(z tree.ZoneKey) int {
	if z.Location == "" || z.Location == tree.BASE64.Root() {
		return 0
	}
	return len(z.Location)
}

// flipUnits orders zones for the final phase: levels, deepest first, each a
// list of units that may flip side by side, most written first. heat may be
// nil; units of equal heat keep their location order.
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
		if a.Collection != b.Collection {
			return a.Collection < b.Collection
		}
		return a.Location < b.Location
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

// flipUnit moves the authority of one unit: freeze, last mirror, stage,
// emit, install. It returns how long the unit had no writer.
func (s *Service) flipUnit(ctx context.Context, transfer storage.CausalTransfer, keys []tree.ZoneKey, known *flipKnown, progress *transferProgress) (time.Duration, error) {
	operation := transfer.Certificate.Operation
	target := transfer.Certificate.Outputs[0].Holder
	began := time.Now()
	mark := began
	snaps, err := s.Store.FreezeZones(operation, keys)
	mark = progress.add("freeze", mark, 0)
	if err != nil {
		return 0, fmt.Errorf("freeze-unit: %w", err)
	}
	part := wireTransfer(transfer)
	part.Snapshots = snaps
	local := known.of(snaps)
	_, err = s.copyAndMirror(ctx, part, local)
	known.merge(local)
	mark = progress.add("mirror", mark, 0)
	if err != nil {
		return 0, fmt.Errorf("mirror-unit: %w", err)
	}
	_, err = s.call(ctx, target.Host, Request{Kind: "stage-zone", Operation: operation, Transfer: &part})
	mark = progress.add("stage", mark, 0)
	if err != nil {
		return 0, fmt.Errorf("stage-unit: %w", err)
	}
	zts, err := s.Store.EmitZoneTransfers(operation, keys)
	mark = progress.add("emit", mark, 0)
	if err != nil {
		return 0, fmt.Errorf("emit-unit: %w", err)
	}
	install := Request{Kind: "install-zone", Operation: operation, ZoneTransfers: zts}
	if len(zts) > 0 {
		install.ZoneTransfer = &zts[0]
	}
	_, err = s.call(ctx, target.Host, install)
	held := time.Since(began)
	if err == nil {
		err = s.Store.AckZoneInstalls(operation, keys)
	}
	progress.add("install", mark, len(keys))
	if err != nil {
		return 0, fmt.Errorf("install-unit: %w", err)
	}
	return held, nil
}

// flipLevel flips the units of one level, flipUnitsInFlight at a time. After
// a failure no further unit starts; those in flight end on their own.
func (s *Service) flipLevel(ctx context.Context, transfer storage.CausalTransfer, units [][]tree.ZoneKey, known *flipKnown, progress *transferProgress) error {
	var wait sync.WaitGroup
	var mu sync.Mutex
	var failed error
	flight := s.FlipUnitsInFlight
	if flight < 1 {
		flight = flipUnitsInFlight
	}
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
			held, err := s.flipUnit(ctx, transfer, unit, known, progress)
			mu.Lock()
			defer mu.Unlock()
			if err != nil && failed == nil {
				failed = err
			}
			if err == nil {
				progress.held(held)
			}
		}(unit)
	}
	wait.Wait()
	if failed != nil {
		return failed
	}
	return ctx.Err()
}

// flipKnown shares the receiver's progress per zone (see handoffJobs.known)
// between the units of a level: each works on the entries of its own zones.
type flipKnown struct {
	mu    sync.Mutex
	known map[string]uint64
}

func (k *flipKnown) of(snaps []storage.Snapshot) map[string]uint64 {
	k.mu.Lock()
	defer k.mu.Unlock()
	local := make(map[string]uint64, len(snaps))
	for _, snap := range snaps {
		if after, ok := k.known[zoneKey(snap)]; ok {
			local[zoneKey(snap)] = after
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
