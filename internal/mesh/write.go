package mesh

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/metrics"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// handleWrite applies or forwards one write after Handle validated its wire
// metadata. Handle alone decorates the response; storage decides authority.
func (s *Service) handleWrite(ctx context.Context, request Request) (out Response, err error) {
	if request.Record == nil {
		return out, storage.ErrNotReady
	}
	for _, visited := range request.Visited {
		if visited == s.Self.Owner {
			return out, storage.ErrNotOwner
		}
	}
	request.Visited = append(append([]causal.Owner(nil), request.Visited...), s.Self.Owner)
	// CAP-2: the token pays for a write this vnode applies. Every way out
	// that does not apply here (refused, relayed, failed) gives it back,
	// once; the local retry after a cutover keeps the token it holds.
	capped := s.WriteRate > 0
	if capped && !s.writeCap.take(s.WriteRate, time.Now()) {
		// Admission pays only for local work. An exhausted former owner must
		// still route the zones it already ceded to their actual destination.
		zone, e := tree.NewZoneKey(request.Record.Collection, request.Record.Location)
		if e != nil {
			return out, e
		}
		holder, e := s.Store.ZoneHolder(zone)
		if e != nil {
			return out, e
		}
		if holder.Valid() && holder.Owner != s.Self.Owner {
			forwarded := request
			forwarded.Hops++
			metrics.Writes.Relayed.Add(1)
			return s.relayWrite(ctx, zone.Key(), holder, request.Hops == 0, forwarded)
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
	defer release() // every unsuccessful local exit refunds admission once
	out.Mutation, out.Previous, out.Applied, err = s.Store.ApplyRecordContext(ctx, request.RequestID, *request.Record)
	if errors.Is(err, storage.ErrNotOwner) || errors.Is(err, storage.ErrFrozen) || errors.Is(err, storage.ErrNotReady) {
		zone, e := tree.NewZoneKey(request.Record.Collection, request.Record.Location)
		if e != nil {
			return out, e
		}
		// With the per-zone transfers this disk holds (XFER-KEYS-1): a
		// flipped zone is forwarded to its receiver.
		holder, e := s.Store.ZoneHolder(zone)
		if e != nil {
			return out, e
		}
		if holder.Owner == s.Self.Owner && errors.Is(err, storage.ErrFrozen) && s.waitCutover(ctx, zone) {
			if holder, e = s.Store.ZoneHolder(zone); e != nil {
				return out, e
			}
			if holder.Owner == s.Self.Owner {
				// The cutover ended with this disk still named. Recheck its
				// durable permission once; a remaining fence still refuses.
				out.Mutation, out.Previous, out.Applied, err = s.Store.ApplyRecordContext(ctx, request.RequestID, *request.Record)
			}
		}
		if err != nil {
			release()
			if holder.Owner == s.Self.Owner && errors.Is(err, storage.ErrFrozen) {
				return out, err
			}
			forwarded := request
			forwarded.Hops++
			metrics.Writes.Relayed.Add(1)
			return s.relayWrite(ctx, zone.Key(), holder, request.Hops == 0, forwarded)
		}
	}
	if err != nil {
		return out, err
	}
	capped = false // preserve the successful local admission charge
	if metrics.FirstWriteApplied() {
		slog.Info("first write applied", "after_seconds", metrics.FirstWriteAfter().Seconds())
	}
	if out.Applied {
		s.observeInstalledFirstWrite(*request.Record)
	}
	s.Demand.Add(1)
	metrics.Writes.Hops[min(request.Hops, len(metrics.Writes.Hops)-1)].Add(1)
	out.AppliedBy, err = s.Store.Endpoint(s.Self.Host)
	if err != nil {
		return out, err
	}
	out.AppliedLocally = out.Applied
	if s.ReplicateWrites {
		zone, e := tree.NewZoneKey(request.Record.Collection, request.Record.Location)
		if e != nil {
			return out, e
		}
		out.Durability = s.replicateWrite(ctx, zone, out.Mutation.Seq)
	}

	return out, err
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
	seen := map[causal.Owner]bool{}
	for _, owner := range request.Visited {
		seen[owner] = true
	}
	var out Response
	var failures []error
	discovered := false
	for {
		if len(candidates) == 0 {
			if discovered || !entry || request.Iterative {
				break
			}
			discovered = true
			for _, member := range routing.Current().Active {
				endpoint, e := routing.Placement(member.Name)
				if e == nil {
					candidates = append(candidates, endpoint)
				}
			}
			if len(candidates) == 0 {
				break
			}
		}
		target := candidates[0]
		candidates = candidates[1:]
		if !target.Valid() || seen[target.Owner] {
			continue
		}
		seen[target.Owner] = true
		out, err = s.call(ctx, target.Host, request)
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
