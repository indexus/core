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
	if request.Record == nil || request.Hops >= MaxWriteHops {
		return out, storage.ErrNotReady
	}
	// CAP-2: the token pays for a write this vnode applies. Every way out
	// that does not apply here (refused, relayed, failed) gives it back,
	// once; the local retry after a cutover keeps the token it holds.
	capped := s.WriteRate > 0
	if capped && !s.writeCap.take(s.WriteRate, time.Now()) {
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
		if holder == s.Self && errors.Is(err, storage.ErrFrozen) && s.waitCutover(ctx, zone) {
			if holder, e = s.Store.ZoneHolder(zone); e != nil {
				return out, e
			}
			if holder == s.Self {
				// The cutover ended and the zone is still here (an aborted
				// freeze): retry once. It may still be frozen if the abort
				// is not durable yet; the error then goes back as is.
				out.Mutation, out.Previous, out.Applied, err = s.Store.ApplyRecordContext(ctx, request.RequestID, *request.Record)
			}
		}
		if err != nil {
			release()
			if holder == s.Self {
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
	out.AppliedBy = s.Self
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

// relayWrite forwards a write this disk cannot apply to holder, the disk its
// own transfers or Knowledge name (WRITE-HINT-1). An entry write (entry: Hops
// 0 on arrival) goes instead to the disk that applied this zone's last
// relayed write, when that differs from holder: during a join the receiver
// writes a zone from its install, while this disk learns the new holder only
// when the transfer reaches its Knowledge. The hint is never authority: the
// target verifies its own (writableIn) and relays what it does not hold. A
// failed hinted call drops the hint and retries holder once; RequestID makes
// the retry idempotent. An ACK by holder itself retires the hint.
func (s *Service) relayWrite(ctx context.Context, zone tree.Key, holder causal.Holder, entry bool, request Request) (Response, error) {
	target := holder
	if entry {
		s.routeMu.Lock()
		if hint, ok := s.routes.get(zone); ok && hint != s.Self {
			target = hint
		}
		s.routeMu.Unlock()
	}
	out, err := s.call(ctx, target.Host, request)
	if err != nil && target != holder {
		s.routeMu.Lock()
		s.routes.drop(zone, target)
		s.routeMu.Unlock()
		if ctx.Err() != nil || errors.Is(err, storage.ErrWriteOverload) {
			return out, err // the caller retries; holder would relay the same way
		}
		out, err = s.call(ctx, holder.Host, request)
	}
	if entry && err == nil && out.AppliedBy.Valid() {
		s.routeMu.Lock()
		if out.AppliedBy == holder || out.AppliedBy == s.Self {
			s.routes.forget(zone)
		} else {
			s.routes.put(zone, out.AppliedBy)
		}
		s.routeMu.Unlock()
	}
	return out, err
}
