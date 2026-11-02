package cluster

import (
	"context"
	"fmt"

	"github.com/indexus/go-indexus-core/internal/protocol"
)

// DataService checks each data-plane control RPC against the quorum decision.
// The transport separately authenticates the caller as a cluster participant.
type DataService struct {
	Store     *DataStore
	Authority AuthorityClient
}

func (s *DataService) Handle(ctx context.Context, req DataRequest) (DataResponse, error) {
	var out DataResponse
	state, err := s.Authority.Read(ctx)
	if err != nil {
		return out, err
	}
	if req.Cluster != state.Cluster || req.Cluster != s.Store.cluster {
		return out, ErrWrongCluster
	}
	// Recompute identities before any ownership check or durable mutation.
	var zone *protocol.ZoneKey
	switch req.Operation {
	case "scan", "mutations", "mirror":
		zone = &req.Zone

	}
	if zone != nil {
		actual, err := protocol.NewZoneKey(zone.Collection, zone.Location)
		if err != nil {
			return out, err
		}
		if actual != *zone {
			return out, ErrConflict
		}
	}
	if err := s.Store.Reconcile(state); err != nil {
		return out, err
	}
	if req.Operation == "reconcile" {
		return out, nil
	}
	out.Topology = state.Topology
	if req.Operation == "write" {
		if req.Record == nil {
			return out, fmt.Errorf("record required")
		}
		m, applied, err := s.Store.Apply(req.Generation, req.RequestID, *req.Record)
		out.Applied = applied
		out.Mutation = &m
		return out, err
	}
	if req.Operation == "scan" {
		if req.Generation != state.Topology.Generation {
			return out, ErrNotOwner
		}
		out.Inventory, err = s.Store.Scan(req.Zone, req.Generation)
		return out, err
	}
	intent := state.Transactions[req.Transaction]
	if intent == nil || intent.Status != "preparing" || state.Pending != intent.ID {
		return out, ErrConflict
	}
	base, err := intent.Base.View()
	if err != nil {
		return out, err
	}
	source := base.HasName(s.Store.node)
	next, err := intentNext(intent)
	if err != nil {
		return out, err
	}
	receiver := func(z ZoneSeal) bool {
		return next.NameOf(next.Owner(z.Zone.ID)) == s.Store.node && base.NameOf(base.Owner(z.Zone.ID)) != s.Store.node
	}
	switch req.Operation {
	case "prepare":
		for _, snap := range req.Snapshots {
			actual, e := protocol.NewZoneKey(snap.Zone.Collection, snap.Zone.Location)
			if e != nil || actual != snap.Zone || !receiver(ZoneSeal{Zone: snap.Zone}) || base.NameOf(base.Owner(snap.Zone.ID)) != req.Source {
				return out, ErrNotOwner
			}
		}
		out.Progress, err = s.Store.Prepare(intent.ID, req.Source, req.Snapshots)
	case "certify-batch":
		for _, seal := range req.Seals {
			if e := canonicalSeal(seal); e != nil {
				return out, e
			}
			if !receiver(seal) || base.NameOf(base.Owner(seal.Zone.ID)) != req.Source {
				return out, ErrNotOwner
			}
		}
		out.Receipts, err = s.Store.CertifyBatch(intent.ID, req.Source, req.Seals)
	case "inventory":
		if !source {
			return out, ErrNotOwner
		}
		out.Inventory, err = s.Store.Inventory(true)
	case "mutations":
		if !source || base.NameOf(base.Owner(req.Zone.ID)) != s.Store.node {
			return out, ErrNotOwner
		}
		out.Mutations, err = s.Store.Mutations(req.Zone, req.After, req.Through)
	case "freeze":
		if !source || req.BaseDigest != base.Digest {
			return out, ErrNotOwner
		}
		fence, e := s.Store.Freeze(intent.ID, base.Digest)
		out.Fence = &fence
		err = e
	case "mirror":
		if !receiver(ZoneSeal{Zone: req.Zone}) {
			return out, ErrNotOwner
		}
		err = s.Store.Mirror(intent.ID, req.Zone, req.Mutations)
	default:
		err = fmt.Errorf("unknown data operation %q", req.Operation)
	}
	return out, err
}

func intentNext(tx *Transaction) (*protocol.View, error) {
	base, err := tx.Base.View()
	if err != nil {
		return nil, err
	}
	return protocol.Apply(base, tx.Plan.Delta())
}
