package mesh

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// Convergent replication, step 3, sync half (docs/design/
// convergent-replication-wiring.md): an owner brings the shadow copies of its
// zones up to date on the other members of each zone's R(z). The same pieces
// as a handoff copy: a first snapshot, then the zone's mutations after the
// sequence the member holds, batched across zones. It changes no
// acknowledgement yet, and grants nothing: shadow copies are never read.
const (
	KindShadowSeqs    = "shadow-seqs"
	KindShadowPreload = "shadow-preload"
	KindShadowMirror  = "shadow-mirror"
)

// machineOf names a holder's machine for R(z): the host without its port. A
// holder named without a port is its own machine (tests, local agents).
func machineOf(h causal.Holder) string {
	if host, _, err := net.SplitHostPort(h.Host); err == nil {
		return host
	}
	return h.Host
}

// Replicate syncs every zone this disk may write to the other members of its
// R(z). One failing member does not hold back the others; their errors are
// joined.
func (s *Service) Replicate(ctx context.Context) error {
	routing, err := s.Store.CausalRouting()
	if err != nil {
		return err
	}
	owned, err := s.Store.OwnedSeqs()
	if err != nil {
		return err
	}
	machine := s.ReplicaMachine
	if machine == nil {
		machine = machineOf
	}
	byMember := map[causal.Holder][]storage.ZoneSeq{}
	for _, zs := range owned {
		for _, member := range replicas(routing, zs.Zone, machine) {
			if member != s.Self {
				byMember[member] = append(byMember[member], zs)
			}
		}
	}
	var failures []error
	for member, zones := range byMember {
		for start := 0; start < len(zones); start += mirrorBatchZones {
			if err := s.syncShadows(ctx, member, zones[start:min(start+mirrorBatchZones, len(zones))]); err != nil {
				failures = append(failures, fmt.Errorf("replicate to %s: %w", member.VNode, err))
				break
			}
		}
	}
	return errors.Join(failures...)
}

// syncShadows asks member which of zones it holds and through which
// sequence, sends a first copy of the others and the mutations it lacks.
func (s *Service) syncShadows(ctx context.Context, member causal.Holder, zones []storage.ZoneSeq) error {
	keys := make([]tree.ZoneKey, len(zones))
	for i, zs := range zones {
		keys[i] = zs.Zone
	}
	held, err := s.call(ctx, member.Host, Request{Kind: KindShadowSeqs, Owner: s.Self, Zones: keys})
	if err != nil {
		return err
	}
	var snaps []storage.Snapshot
	var ranges []storage.MutationRange
	for _, zs := range zones {
		seq, ok := held.Progress[zoneKeyString(zs.Zone)]
		switch {
		case !ok:
			snap, err := s.Store.Snapshot(zs.Zone)
			if err != nil {
				return err
			}
			snaps = append(snaps, snap)
		case seq < zs.Seq:
			ranges = append(ranges, storage.MutationRange{Zone: zs.Zone, After: seq, Through: zs.Seq})
		}
	}
	if len(snaps) > 0 {
		if err := s.shipCatalog(ctx, member.Host); err != nil {
			return err
		}
		if _, err := s.call(ctx, member.Host, Request{Kind: KindShadowPreload, Owner: s.Self, Transfer: &storage.CausalTransfer{Snapshots: snaps}}); err != nil {
			return err
		}
	}
	if len(ranges) == 0 {
		return nil
	}
	batch, err := s.Store.MutationsBatch(ranges)
	if err != nil {
		return err
	}
	_, err = s.call(ctx, member.Host, Request{Kind: KindShadowMirror, Owner: s.Self, Batch: batch})
	return err
}

// zoneKeyString is how the store keys a zone in a progress map.
func zoneKeyString(z tree.ZoneKey) string { return z.Collection + "\x00" + z.Location }

// handleShadow serves the member side of Replicate.
func (s *Service) handleShadow(request Request) (Response, error) {
	var out Response
	owner := request.Owner
	if !owner.Valid() || owner == s.Self {
		return out, causal.ErrConflict
	}
	s.RecordOwnerHeard(owner)
	var err error
	switch request.Kind {
	case KindShadowSeqs:
		out.Progress, err = s.Store.ShadowSeqs(owner, request.Zones)
	case KindShadowPreload:
		if request.Transfer == nil {
			return out, causal.ErrConflict
		}
		out.Progress, err = s.Store.PreloadShadow(owner, request.Transfer.Snapshots)
	case KindShadowMirror:
		err = s.Store.MirrorShadow(owner, request.Batch)
	}
	return out, err
}

// Durability of an acknowledged write (ACK-1).
const (
	DurabilityReplicated = "replicated" // on the owner and one other member of R(z)
	DurabilityLocal      = "local"      // on the owner only: no member answered in time
)

// ackTimeout bounds the wait for one member's copy of a write (T_ack).
var ackTimeout = time.Second

// replicateWrite brings the other members of zone's R(z) to the write's
// sequence and returns DurabilityReplicated as soon as one holds it, or
// DurabilityLocal when none did within ackTimeout or when R(z) has no other
// machine. A member that answered later, or not at all, is caught up by
// Replicate.
func (s *Service) replicateWrite(ctx context.Context, zone tree.ZoneKey, seq uint64) string {
	routing, err := s.Store.CausalRouting()
	if err != nil {
		return DurabilityLocal
	}
	machine := s.ReplicaMachine
	if machine == nil {
		machine = machineOf
	}
	var members []causal.Holder
	for _, m := range replicas(routing, zone, machine) {
		if m != s.Self {
			members = append(members, m)
		}
	}
	if len(members) == 0 {
		return DurabilityLocal
	}
	ctx, cancel := context.WithTimeout(ctx, ackTimeout)
	defer cancel()
	held := make(chan bool, len(members))
	for _, member := range members {
		go func() { held <- s.syncShadows(ctx, member, []storage.ZoneSeq{{Zone: zone, Seq: seq}}) == nil }()
	}
	for range members {
		select {
		case ok := <-held:
			if ok {
				return DurabilityReplicated
			}
		case <-ctx.Done():
			return DurabilityLocal
		}
	}
	return DurabilityLocal
}
