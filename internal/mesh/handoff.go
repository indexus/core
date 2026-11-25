package mesh

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/metrics"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

func handoffKey(r Request) string {
	if r.Operation.Valid() {
		return r.Operation.String()
	}
	return fmt.Sprintf("proposal:%x", causal.Hash(struct {
		Input  causal.Digest
		Target causal.Endpoint
		Region tree.Region
	}{r.Input, r.Target, r.Region}))
}

// A gate protects one installed input, not membership or unrelated rights.
func (s *Service) handoff(ctx context.Context, r Request) error {
	originalKey := handoffKey(r)
	state, err := s.Store.CausalState()
	if err != nil {
		return err
	}
	if r.Operation.Valid() {
		tr, found := state.Transfers[r.Operation]
		if !found {
			return storage.ErrNotReady
		}
		if tr.Cession.Source.Owner != s.Self.Owner {
			return storage.ErrNotOwner
		}
		r.Input = tr.Cession.Input.ID // never gate an operation by a caller's stale input
	} else {
		// Resume a real pinned predecessor before choosing any replacement. This
		// also recovers an abandoned job without a background maintenance worker.
		for id, tr := range state.Transfers {
			c := tr.Cession
			if c.Source.Owner != s.Self.Owner || c.Input.ID != r.Input || tr.Phase == causal.TransferInstalled || tr.Phase == causal.TransferCancelled {
				continue
			}
			if err = s.handoff(ctx, Request{Kind: "handoff", Operation: id, Input: c.Input.ID, Target: c.Target, Region: c.Region}); err != nil {
				return err
			}
			return storage.ErrConflict
		}
		if _, exists := state.Permissions.Find(r.Input); !exists {
			return storage.ErrConflict
		}
		if r.Subdivide {
			r.Region, err = s.Store.HandoffGrain(ctx, r.Region, handoffGrainZones, transferLotBytes)
			if err != nil {
				return err
			}
			piece, e := s.Store.PartitionRight(r.Input, r.Region)
			if e != nil {
				return e
			}
			r.Input, r.Region = piece.ID, piece.Region
			s.jobs.bindRight(originalKey, piece.ID)
		}
	}
	// The actual installed piece is the only gate. Its local complements were
	// already released by PartitionRight, before admission, bytes or any fence.
	release, err := s.handoffRights.acquire(ctx, r.Input)
	if err != nil {
		return err
	}
	defer release()
	return s.handoffLocked(ctx, r)
}

func (s *Service) handoffLocked(ctx context.Context, r Request) (err error) {
	state, err := s.Store.CausalState()
	if err != nil {
		return err
	}
	if !r.Operation.Valid() {
		if r.Target.VNode == s.Self.VNode && r.Target.Owner != s.Self.Owner && (state.Moving == nil || *state.Moving != r.Target) {
			return storage.ErrNotReady
		}
		m, e := state.MembershipReplica()
		if e != nil {
			return e
		}
		for _, member := range m.Export().Members {
			if member.VNode.Name == r.Target.VNode && member.Retired {
				return causal.ErrConflict
			}
		}
	}

	var offer storage.CausalTransfer
	if r.Operation.Valid() {
		var ok bool
		offer, ok = state.Transfers[r.Operation]
		if !ok {
			return storage.ErrNotReady
		}
		if offer.Cession.Source.Owner != s.Self.Owner {
			return storage.ErrNotOwner
		}
	} else {
		// A crashed predecessor can still pin this input. Finish its exact durable
		// decision before replanning; never choose another successor for a fence.
		for id, pending := range state.Transfers {
			if pending.Cession.Source.Owner != s.Self.Owner || pending.Cession.Input.ID != r.Input || (pending.Phase == causal.TransferInstalled || pending.Phase == causal.TransferCancelled) {
				continue
			}
			if pending.Cession.Target == r.Target && pending.Cession.Region == r.Region {
				r.Operation = id
				return s.handoffLocked(ctx, r)
			}
			c := pending.Cession
			if e := s.handoffLocked(ctx, Request{Kind: "handoff", Operation: id, Input: c.Input.ID, Target: c.Target, Region: c.Region}); e != nil {
				return e
			}
			return storage.ErrConflict
		}
		offer, err = s.Store.BeginCausal(ctx, r.Input, r.Target, r.Region)
		if err != nil {
			return err
		}
	}
	if !offer.Discovered && offer.Phase < causal.TransferSealed {
		c := offer.Cession
		offer, err = s.Store.BeginCausal(ctx, c.Input.ID, c.Target, c.Region)
		if err != nil {
			return err
		}
	}
	c := offer.Cession
	id := c.ID
	metrics.HandoffStarted(id.String(), c.Target.Host)
	defer func() {
		if errors.Is(err, storage.ErrReceiverClosed) || errors.Is(err, storage.ErrDataCapacity) {
			if abortErr := s.Store.AbortCausal(id); abortErr == nil {
				if cancelErr := s.finishCancellation(ctx, c); cancelErr == nil {
					err = storage.ErrConflict
				}
			}
		}
		done := false
		if latest, e := s.Store.CausalState(); e == nil {
			tr, exists := latest.Transfers[id]
			done = !exists || tr.Phase == causal.TransferInstalled
		}
		if err != nil {
			slog.Warn("handoff interrupted", "operation", id, "target", c.Target.Host, "err", err)
		}
		metrics.HandoffEnded(id.String(), done)
		if done {
			s.jobs.forget(id)
		}
	}()
	if offer.Phase == causal.TransferCancelled {
		return s.finishCancellation(ctx, c)
	}
	if offer.Phase == causal.TransferInstalled {
		metrics.HandoffPhase(id.String(), "collect")
		return s.Store.CollectTransferred(id)
	}
	scopeDone := s.beginRegionCutover(id, c.Region)
	defer s.endRegionCutover(id, scopeDone)
	if offer.Phase >= causal.TransferIssued {
		routing, e := s.Store.CausalRouting()
		if e != nil {
			return e
		}
		if routing.ReceiverDrained(c.Target) {
			metrics.HandoffPhase(id.String(), "complete-region")
			if err = s.Store.CompleteCausal(id); err == nil {
				metrics.Handoffs.Given.Add(1)
			}
			return err
		}
		metrics.HandoffPhase(id.String(), "install-region")
		if _, err = s.endpointCall(ctx, c.Target, Request{Kind: "install", Cession: &c}); err != nil {
			return err
		}
		metrics.HandoffPhase(id.String(), "complete-region")
		if err = s.Store.CompleteCausal(id); err == nil {
			metrics.Handoffs.Given.Add(1)
		}
		return err
	}
	if c.Ticket == 0 {
		response, e := s.endpointCall(ctx, c.Target, Request{Kind: "admit", Cession: &c})
		if e != nil {
			return e
		}
		if response.Cession == nil || response.Cession.Binding() != c.Binding() {
			return causal.ErrConflict
		}
		c = *response.Cession
		if err = s.Store.BindCausal(id, c.Ticket); err != nil {
			return err
		}
		offer.Cession = c
	}
	if offer.Phase < causal.TransferReady {
		// Header-only first preload confirms the receiver's reserved ticket. Even an
		// empty address range must obtain this durable receipt before any fence.
		part := wireTransfer(offer)
		if _, err = s.endpointCall(ctx, c.Target, Request{Kind: "preload", Transfer: &part}); err != nil {
			if errors.Is(err, storage.ErrNotReady) {
				return fmt.Errorf("%w: tentative admission no longer open", storage.ErrReceiverClosed)
			}
			return err
		}
		if err = s.Store.ConfirmCausal(id); err != nil {
			return err
		}
	}
	known := s.jobs.progress(id)
	const maxWarmCloseDrains = 6
	prevMoved := -1
	for drain := 0; ; drain++ {
		if err = s.resumeZoneInstalls(ctx, offer); err != nil {
			return err
		}
		moved, e := s.transferZones(ctx, id, known)
		if e != nil {
			return fmt.Errorf("transfer-zones: %w", e)
		}
		if drain >= maxWarmCloseDrains || drain >= 2 && moved > flipUnitZones && moved >= prevMoved*3/4 {
			offer, err = s.Store.ForceFreezeRegion(id)
			break
		}
		prevMoved = moved
		metrics.HandoffPhase(id.String(), "fence-region")
		offer, err = s.Store.FreezeRegion(id)
		if !errors.Is(err, storage.ErrNotReady) || ctx.Err() != nil {
			break
		}
	}
	if err != nil {
		return fmt.Errorf("freeze-region: %w", err)
	}
	if _, err = s.transferZones(ctx, id, known); err != nil {
		return fmt.Errorf("transfer-stragglers: %w", err)
	}
	metrics.HandoffPhase(id.String(), "seal-region")
	offer, err = s.Store.SealCausalRegion(id)
	if err != nil {
		return fmt.Errorf("seal-region: %w", err)
	}
	// Consolidation carries only snapshots not already installed as point rights.
	zones, err := s.Store.TransferZones(id)
	if err != nil {
		return err
	}
	flipped := make(map[tree.ZoneKey]bool, len(zones))
	for _, z := range zones {
		flipped[z.Zone] = z.Acked
	}
	remaining := offer.Snapshots[:0:0]
	for _, snap := range offer.Snapshots {
		if !flipped[snap.Zone] {
			remaining = append(remaining, snap)
		}
	}
	offer.Snapshots = remaining
	if len(remaining) > 0 {
		if err = s.copyAndMirror(ctx, offer, known); err != nil {
			return err
		}
	}
	metrics.HandoffPhase(id.String(), "stage-region")
	if _, err = s.endpointCall(ctx, c.Target, Request{Kind: "stage", Transfer: &offer}); err != nil {
		return fmt.Errorf("stage: %w", err)
	}
	metrics.HandoffPhase(id.String(), "emit-region")
	c, err = s.Store.EmitCausal(id)
	if err != nil {
		return fmt.Errorf("emit: %w", err)
	}
	metrics.HandoffPhase(id.String(), "install-region")
	if _, err = s.endpointCall(ctx, c.Target, Request{Kind: "install", Cession: &c}); err != nil {
		return fmt.Errorf("install: %w", err)
	}
	metrics.HandoffPhase(id.String(), "complete-region")
	if err = s.Store.CompleteCausal(id); err != nil {
		return err
	}
	metrics.Handoffs.Given.Add(1)
	s.membershipTransport().schedule(c.Target.Host, s.membershipSend)
	return nil
}

func (s *Service) hasNewPendingZone(id causal.TransferID, planned map[tree.Key]struct{}) (bool, error) {
	zones, err := s.Store.TransferZones(id)
	if err != nil {
		return false, err
	}
	for _, st := range zones {
		if !st.Transferred {
			if _, ok := planned[st.Zone.Key()]; !ok {
				return true, nil
			}
		}
	}
	return false, nil
}

func (s *Service) transferZones(ctx context.Context, operation causal.TransferID, known map[string]uint64) (moved int, err error) {
	progress := newTransferProgress(operation.String())
	defer func() {
		moved = progress.zones
		progress.log(err)
	}()
	shared := &flipKnown{known: known}
	sizer := newAdaptiveUnit(s.FlipUnitZones)
	rebuilds := 0
	for pass := 0; ; {
		mark := time.Now()
		state, err := s.Store.CausalState()
		progress.add("state", mark, 0)
		if err != nil {
			return 0, err
		}
		transfer, ok := state.Transfers[operation]
		if !ok {
			return 0, storage.ErrNotReady
		}
		zones, err := s.Store.TransferZones(operation)
		if err != nil {
			return 0, err
		}
		var pending []tree.ZoneKey
		var frozen map[tree.Key]bool
		planned := make(map[tree.Key]struct{}, len(zones))
		for _, st := range zones {
			if st.Transferred {
				continue
			}
			pending = append(pending, st.Zone)
			k := st.Zone.Key()
			planned[k] = struct{}{}
			if st.Frozen {
				if frozen == nil {
					frozen = map[tree.Key]bool{}
				}
				frozen[k] = true
			}
		}
		if len(pending) == 0 {
			return 0, nil
		}
		size := s.FlipUnitZones
		if size < 1 {
			size = flipUnitZones
		}
		heat := s.Heat
		if len(frozen) > 0 {
			base := heat
			heat = func(k tree.Key) int64 {
				v := int64(0)
				if base != nil {
					v = base(k)
				}
				if frozen[k] {
					return 1<<48 + v
				}
				return v
			}
		}
		rebuilt := false
		for _, units := range flipUnits(pending, heat, size) {
			err := s.flipLevel(ctx, transfer, units, shared, progress, sizer)
			if err == nil {
				continue
			}
			if transfer.Phase < causal.TransferSealed && ctx.Err() == nil && errors.Is(err, storage.ErrNotReady) && rebuilds < maxChildRebuilds {
				// A child born during a parent's copy joins the MigrationSet in
				// its write transaction. Rebuild only if a genuinely new zone
				// appeared, without advancing pass or spinning on other errors.
				if added, checkErr := s.hasNewPendingZone(operation, planned); checkErr == nil && added {
					rebuilds++
					rebuilt = true
					break
				}
			}
			return 0, err
		}
		if rebuilt {
			continue
		}
		// Two pre-freeze passes: existing zones, then zones born meanwhile.
		// Under sustained zone creation FreezeRegion closes the door, and the
		// post-freeze call drains every remaining straggler.
		pass++
		if transfer.Phase < causal.TransferSealed && pass >= 2 {
			return 0, nil
		}
	}
}
