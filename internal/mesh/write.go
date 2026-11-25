package mesh

import (
	"context"
	"errors"
	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/metrics"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
	"log/slog"
	"time"
)

func cutoverRefusal(err error) bool {
	return errors.Is(err, storage.ErrFrozen) || errors.Is(err, storage.ErrNotOwner) || errors.Is(err, storage.ErrNotReady)
}

// handleWrite retries once after a local cutover actually completes. Successful
// relays to an already installed lot never wait for regional consolidation.
func (s *Service) handleWrite(ctx context.Context, r Request) (Response, error) {
	if r.Record == nil || r.Hops < 0 {
		return Response{}, storage.ErrNotReady
	}
	for _, owner := range r.Visited {
		if owner == s.Self.Owner {
			return Response{}, storage.ErrNotOwner
		}
	}
	zone, err := tree.NewZoneKey(r.Record.Collection, r.Record.Location)
	if err != nil {
		return Response{}, err
	}
	r.Visited = append(append([]causal.Owner(nil), r.Visited...), s.Self.Owner)
	for attempt := 0; attempt < 2; attempt++ {
		out, err := s.writeAttempt(ctx, r, zone, attempt > 0)
		if err == nil || attempt != 0 || !cutoverRefusal(err) || !s.waitCutover(ctx, zone) {
			return out, err
		}
	}
	return Response{}, storage.ErrNotReady
}

func (s *Service) writeAttempt(ctx context.Context, r Request, zone tree.ZoneKey, afterCutover bool) (out Response, err error) {
	// Quiesce only this lot before preparing its MVCC fence. Writers already
	// inside Apply drain normally; new arrivals cannot invalidate every CAS.
	// Once ceded, forward immediately even if the install ACK is still lost.
	if done := s.lotCutoverSignal(zone); done != nil {
		holder, e := s.Store.ZoneHolder(zone)
		if e != nil {
			return out, e
		}
		if holder.Valid() && holder.Owner != s.Self.Owner {
			return s.forwardWrite(ctx, zone, holder, r, afterCutover)
		}
		if !awaitCutover(ctx, done) {
			if ctx.Err() != nil {
				return out, ctx.Err()
			}
			return out, storage.ErrFrozen
		}
	}
	capped := s.WriteRate > 0
	if capped && !s.writeCap.take(s.WriteRate, time.Now()) {
		holder, e := s.Store.ZoneHolder(zone)
		if e != nil {
			return out, e
		}
		if holder.Valid() && holder.Owner != s.Self.Owner {
			return s.forwardWrite(ctx, zone, holder, r, afterCutover)
		}
		s.Demand.Add(1)
		return out, storage.ErrWriteOverload
	}
	release := func() {
		if capped {
			capped = false
			s.writeCap.refund()
		}
	}
	defer release()
	out.Mutation, out.Previous, out.Applied, err = s.Store.ApplyRecordContext(ctx, r.RequestID, *r.Record)
	if cutoverRefusal(err) {
		holder, e := s.Store.ZoneHolder(zone)
		if e != nil {
			return out, e
		}
		if holder.Owner == s.Self.Owner && errors.Is(err, storage.ErrFrozen) {
			return out, err
		}
		release()
		return s.forwardWrite(ctx, zone, holder, r, afterCutover)
	}
	if err != nil {
		return out, err
	}
	capped = false
	if metrics.FirstWriteApplied() {
		slog.Info("first write applied", "after_seconds", metrics.FirstWriteAfter().Seconds())
	}
	if out.Applied {
		s.observeInstalledFirstWrite(*r.Record)
	}
	s.Demand.Add(1)
	metrics.Writes.Hops[min(r.Hops, len(metrics.Writes.Hops)-1)].Add(1)
	out.AppliedBy, err = s.Store.Endpoint(s.Self.Host)
	if err != nil {
		return out, err
	}
	// The applier advertises its installed piece, never a cell guessed by an
	// entry from membership. This also teaches routes on locally applied ACKs.
	region := s.Store.WriteRegionHint(zone.ID)
	out.AppliedRegion = &region
	out.AppliedLocally = out.Applied
	if s.ReplicateWrites {
		out.Durability = s.replicateWrite(ctx, zone, out.Mutation.Seq)
	}
	return out, nil
}

func (s *Service) forwardWrite(ctx context.Context, zone tree.ZoneKey, holder causal.Endpoint, r Request, afterCutover bool) (Response, error) {
	forwarded := r
	if afterCutover && holder.Owner != s.Self.Owner {
		// The destination was visited before its permission became installed.
		// Revisit only that destination after this disk's barrier completed; keep
		// this disk in Visited so an unsuccessful retry cannot bounce back here.
		forwarded.Visited = make([]causal.Owner, 0, len(r.Visited))
		for _, owner := range r.Visited {
			if owner != holder.Owner {
				forwarded.Visited = append(forwarded.Visited, owner)
			}
		}
	}
	forwarded.Hops++
	metrics.Writes.Relayed.Add(1)
	return s.relayWrite(ctx, zone.Key(), holder, r.Hops == 0, forwarded)
}

// relayWrite uses current successor pointers and recent ACKs as hints. Every
// endpoint still checks its local installed right; a finite visited set makes
// stale routing terminate without a cluster-size protocol ceiling.
func (s *Service) relayWrite(ctx context.Context, zone tree.Key, holder causal.Endpoint, entry bool, request Request) (Response, error) {
	candidates := []causal.Endpoint{}
	routing, err := s.Store.CausalRouting()
	if err != nil {
		return Response{}, err
	}
	if entry {
		s.routeMu.Lock()
		hint, ok := s.routes.get(zone)
		s.routeMu.Unlock()
		if ok {
			if resolved, e := routing.Resolve(hint); e == nil {
				candidates = append(candidates, resolved)
			}
		}
	}
	if holder.Valid() {
		if resolved, e := routing.Resolve(holder); e == nil {
			candidates = append(candidates, resolved)
		}
	}
	if entry && !request.Iterative {
		// The genesis holder is the durable predecessor of the initial address
		// space. Its successor directory bridges a placement member which has
		// not acquired that address yet, without probing every member.
		_, genesis := routing.Identity()
		if predecessor, e := routing.Resolve(genesis.Holder); e == nil {
			candidates = append(candidates, predecessor)
		}
	}
	seen := map[causal.Owner]bool{}
	for _, owner := range request.Visited {
		seen[owner] = true
	}
	var out Response
	var failures []error
	for len(candidates) > 0 {
		target := candidates[0]
		candidates = candidates[1:]
		if !target.Valid() || seen[target.Owner] {
			continue
		}
		seen[target.Owner] = true
		out, err = s.callWrite(ctx, target, request)
		if err == nil {
			if entry && out.AppliedBy.Valid() {
				s.routeMu.Lock()
				s.routes.put(zone, out.AppliedBy)
				s.routeMu.Unlock()
			}
			return out, nil
		}
		s.routeMu.Lock()
		s.routes.drop(zone, target)
		s.routeMu.Unlock()
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		if errors.Is(err, storage.ErrFrozen) || errors.Is(err, storage.ErrWriteOverload) || errors.Is(err, storage.ErrDataCapacity) {
			return out, err
		}
		failures = append(failures, err)
	}
	if len(failures) == 0 {
		return out, storage.ErrNotOwner
	}
	return out, errors.Join(failures...)
}

// A known successor may be reached between its donor's fence and its install.
// Retry that same endpoint, not unrelated members. Request IDs and installed
// rights make replay safe; transport failures and overload do not trigger it.
func (s *Service) callWrite(ctx context.Context, target causal.Endpoint, request Request) (Response, error) {
	out, err := s.call(ctx, target.Host, request)
	if request.Hops == 1 && !request.Iterative {
		for _, delay := range []time.Duration{25 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond} {
			if !cutoverRefusal(err) {
				break
			}
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return out, ctx.Err()
			case <-timer.C:
			}
			out, err = s.call(ctx, target.Host, request)
		}
	}
	return out, err
}
