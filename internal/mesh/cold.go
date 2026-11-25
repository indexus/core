package mesh

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sort"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/metrics"
	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

const (
	KindColdPin     = "cold-pin"
	KindColdCheck   = "cold-check"
	KindColdRelease = "cold-release"
	KindColdWitness = "cold-witness"
)

type ColdProposal struct {
	Operation           string
	Source              causal.Endpoint
	Bytes               int64
	MaxCombinedFraction float64
	HeatBudget          uint64
	// Items the source owns, and the most the survivor may own after the
	// fold (ColdConfig.MaxItems); zero leaves items unchecked.
	Items, MaxItems int64 `json:",omitzero"`
}

// ColdConfig bounds one pair fold (COLD-2). No ADD, global oracle or host
// drain is involved. Byte admission remains the destination's transactional
// hard gate.
//
// Defaults: the survivor stays under 45% of its capacity after the fold (a
// split fires near 90%), and up to 1024 writes are tolerated on either side
// before a new piece starts.
type ColdConfig struct {
	MaxCombinedFraction float64
	HeatBudget          uint64
	// MaxItems, when positive, admits a fold only if the survivor's items
	// plus the source's stay under it. With item-driven scaling it is half
	// the split threshold: a fold over the threshold is split again at once
	// (REM-124).
	MaxItems int64
}

const (
	DefaultColdCombinedFraction = 0.45
	DefaultColdHeatBudget       = 1024
)

func (c ColdConfig) defaults() ColdConfig {
	if c.MaxCombinedFraction <= 0 {
		c.MaxCombinedFraction = DefaultColdCombinedFraction
	}
	if c.HeatBudget == 0 {
		c.HeatBudget = DefaultColdHeatBudget
	}
	return c
}

// hot reports activity beyond a fold's budget.
func hot(activity, since, budget uint64) bool { return activity-since > budget }

// Compact folds this vnode into a pinned survivor whose post-remove cell covers
// it completely. This is a conservative retire-only balloon primitive. Every
// native token, including empty keyspace, is transferred using the normal
// durable handoff. Incoming pins/drains cannot cycle: a disk cannot hold both.
func (s *Service) Compact(ctx context.Context, config ColdConfig) error {
	s.coldMu.Lock()
	defer s.coldMu.Unlock()
	config = config.defaults()
	status, err := s.Store.ColdStatus()
	if err != nil {
		return err
	}
	work := status.Drain
	if work == nil {
		snapshot, err := s.Store.CausalRouting()
		if err != nil {
			return err
		}
		root, _ := snapshot.Identity()
		if root.Name == s.VNode.Name {
			return protocol.ErrNoBetterConfiguration
		}
		view := snapshot.Current()
		if !view.HasName(s.VNode.Name) {
			return storage.ErrNotOwner
		}
		cell, err := tree.Cell(view, s.VNode.Name)
		if err != nil {
			return err
		}
		sourceID, _ := view.IDOf(s.VNode.Name)
		view.Remove(s.VNode.Name)
		candidates := append([]tree.VNodeDescriptor(nil), view.Active...)
		sort.Slice(candidates, func(i, j int) bool { return string(candidates[i].ID[:]) < string(candidates[j].ID[:]) })
		var target causal.Endpoint
		for _, candidate := range candidates {
			// Sibling folds are geometrically symmetric. Orient them by a
			// total order (the pinned root ranks first) to avoid two drains
			// repeatedly rejecting each other's pin under a fair scheduler.
			if candidate.Name != root.Name && bytes.Compare(sourceID[:], candidate.ID[:]) < 0 {
				continue
			}
			next, e := tree.Cell(view, candidate.Name)
			if e != nil {
				return e
			}
			if intersection, ok := cell.Intersect(next); !ok || intersection != cell {
				continue
			}
			target, err = snapshot.Placement(candidate.Name)
			if err != nil {
				return err
			}
			break
		}
		if !target.Valid() {
			return protocol.ErrNoBetterConfiguration
		}
		// Geometry stays deterministic; a fresh persisted operation identity prevents
		// a delayed release from an aborted trial from unpinning its successor.
		var nonce [16]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return err
		}
		operation := fmt.Sprintf("cold:%x", causal.Hash(struct {
			Nonce          [16]byte
			Source, Target causal.Endpoint
			Base           [32]byte
			Activity       uint64
		}{nonce, s.Self, target, snapshot.Current().Digest, status.Activity}))
		next, e := s.Store.BeginColdDrain(operation, target, storage.ColdLimits{MaxCombinedFraction: config.MaxCombinedFraction, HeatBudget: config.HeatBudget})
		if e != nil {
			return e
		}
		work = &next
	}
	if work.Witnessed {
		return nil
	}
	proposal := &ColdProposal{Operation: work.Operation, Source: work.Source, Bytes: work.Bytes, MaxCombinedFraction: work.MaxCombinedFraction, HeatBudget: work.HeatBudget}
	if config.MaxItems > 0 {
		totals, err := s.Store.PlanningTotals()
		if err != nil {
			return err
		}
		proposal.Items, proposal.MaxItems = totals.Items, config.MaxItems
	}
	if work.AbortRequested {
		return s.abortCold(ctx, *work, proposal)
	}
	if work.Retirement == nil {
		pin, e := s.call(ctx, work.Target.Host, Request{Kind: KindColdPin, Cold: proposal})
		if e != nil {
			// Only an explicit remote rejection proves no pin was accepted. A lost
			// response keeps the work identity durable for an idempotent retry.
			if errors.Is(e, storage.ErrNotReady) || errors.Is(e, storage.ErrDataCapacity) || errors.Is(e, storage.ErrConflict) {
				_ = s.Store.AbortColdDrain()
			}
			return e
		}
		if pin.ColdPin == nil {
			return storage.ErrNotReady
		}
		if err := s.Store.ConfirmColdPin(*pin.ColdPin); err != nil {
			return err
		}
		dirty := pin.ColdDirty
		for _, piece := range work.Pieces {
			state, e := s.Store.CausalState()
			if e != nil {
				return e
			}
			tr, started := state.Transfers[piece.Operation]
			if started && tr.Phase == causal.TransferInstalled {
				continue
			}
			status, e := s.Store.ColdStatus()
			if e != nil {
				return e
			}
			snapshot, e := s.Store.CausalRouting()
			if e != nil {
				return e
			}
			dirty = dirty || hot(status.Activity, work.Activity, work.HeatBudget) || snapshot.Current().Digest != work.BaseDigest
			if !dirty && !started {
				// COLD-2 skips the final heat check, so look at the
				// survivor's heat before each piece instead.
				checked, e := s.call(ctx, work.Target.Host, Request{Kind: KindColdCheck, Cold: proposal})
				if e != nil {
					return e
				}
				dirty = checked.ColdDirty
			}
			if dirty && !started {
				return s.abortCold(ctx, *work, proposal)
			}
			// A started piece is completed even after heat/cancellation. Rollback of
			// its point flips or emitted certificate would revoke acknowledged writes.
			if e := s.handoff(ctx, Request{Kind: "handoff", Operation: piece.Operation, Input: piece.Input, Region: piece.Region, Target: work.Target}); e != nil {
				return e
			}
		}
		// Every piece is installed: aborting now would only send the data
		// back, so heat is ignored here (COLD-2). The check still proves the
		// survivor holds our pin before the retirement is published.
		if _, e := s.call(ctx, work.Target.Host, Request{Kind: KindColdCheck, Cold: proposal}); e != nil {
			return e
		}
		// Exceptions include empty delegated address space. Deliver that scoped
		// directory before the retiring endpoint may disappear.
		directory, e := s.Store.ReadDirectory()
		if e != nil {
			return e
		}
		if _, e = s.endpointCall(ctx, work.Target, Request{Kind: "directory", Directory: directory}); e != nil {
			return e
		}
		record, e := s.Store.PublishColdRetirement()
		if errors.Is(e, protocol.ErrColdPlanPreempted) {
			return s.abortCold(ctx, *work, proposal)
		}
		if e != nil {
			return e
		}
		work.Retirement = &record
		if s.Activated != nil {
			s.Activated()
		}
	}
	if _, err := s.call(ctx, work.Target.Host, Request{Kind: KindColdWitness, Cold: proposal, Retirement: work.Retirement}); err != nil {
		return err
	}
	if err := s.Store.CompleteColdRetirement(); err != nil {
		return err
	}
	metrics.Handoffs.Folds.Add(1)
	return nil
}
func (s *Service) abortCold(ctx context.Context, work storage.ColdDrain, proposal *ColdProposal) error {
	metrics.Handoffs.FoldsAborted.Add(1)
	// Keep the work identity until release is acknowledged; no orphan pin is
	// forgotten after a lost release ACK. Release itself is idempotent.
	if err := s.Store.RequestColdAbort(); err != nil {
		return err
	}
	if _, err := s.call(ctx, work.Target.Host, Request{Kind: KindColdRelease, Cold: proposal}); err != nil {
		return err
	}
	if err := s.Store.AbortColdDrain(); err != nil {
		return err
	}
	if s.Activated != nil {
		s.Activated()
	}
	return protocol.ErrColdPlanPreempted
}

// ResumeCold is safe after process restart; configuration and piece identities
// are durable. A receiver's pin is released only by its source's final step.
func (s *Service) ResumeCold(ctx context.Context) error {
	status, err := s.Store.ColdStatus()
	if err != nil {
		return err
	}
	if status.Drain == nil || status.Drain.Witnessed {
		return nil
	}
	return s.Compact(ctx, ColdConfig{})
}

func (s *Service) handleCold(r Request) (out Response, err error) {
	switch r.Kind {
	case KindColdPin:
		if r.Cold == nil {
			return out, causal.ErrConflict
		}
		c := r.Cold
		pin, e := s.Store.PinColdSurvivor(c.Operation, c.Source, storage.ColdOffer{Bytes: c.Bytes, MaxCombinedFraction: c.MaxCombinedFraction, Items: c.Items, MaxItems: c.MaxItems})
		if e != nil {
			return out, e
		}
		out.ColdPin = &pin
		status, e := s.Store.ColdStatus()
		out.ColdDirty = hot(status.Activity, pin.Activity, c.HeatBudget)
		return out, e
	case KindColdCheck:
		if r.Cold == nil {
			return out, causal.ErrConflict
		}
		status, e := s.Store.ColdStatus()
		if e != nil {
			return out, e
		}
		if status.Pin == nil || status.Pin.Operation != r.Cold.Operation || status.Pin.Source != r.Cold.Source {
			return out, storage.ErrNotReady
		}
		out.ColdPin = status.Pin
		out.ColdDirty = hot(status.Activity, status.Pin.Activity, r.Cold.HeatBudget)
		return out, nil
	case KindColdRelease:
		if r.Cold == nil {
			return out, causal.ErrConflict
		}
		return out, s.Store.ReleaseColdPin(r.Cold.Operation, r.Cold.Source)
	case KindColdWitness:
		if r.Cold == nil || r.Retirement == nil {
			return out, causal.ErrConflict
		}
		return out, s.Store.WitnessColdRetirement(r.Cold.Operation, r.Cold.Source, *r.Retirement)

	}
	return out, causal.ErrConflict
}
