package mesh

import (
	"context"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/cluster"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

const KindInventoryPrefix = "inventory-prefix"

// QueryPrefix visits the same authority coverage as Query, but asks each disk
// to filter by collection and canonical path before decoding or sending rows.
// The owner of a parent does not necessarily own its descendants, so narrowing
// this list to the parent's route would falsely present a partial result.
func (s *Service) QueryPrefix(ctx context.Context, collection, prefix string) ([]cluster.DataSnapshot, error) {
	zone, err := protocol.NewZoneKey(collection, prefix)
	if err != nil {
		return nil, err
	}
	return s.query(ctx, Request{Kind: KindInventoryPrefix, Zone: zone})
}

func (s *Service) query(ctx context.Context, request Request) ([]cluster.DataSnapshot, error) {
	for attempt := 0; attempt < 8; attempt++ {
		before, err := s.Store.CausalRouting()
		if err != nil {
			return nil, err
		}
		grants, err := before.Grants(causal.Region{})
		if err != nil {
			return nil, err
		}
		digest := before.AuthorityDigest()
		hosts := map[string]bool{}
		var out []cluster.DataSnapshot
		for _, grant := range grants {
			if hosts[grant.Holder.Host] {
				continue
			}
			hosts[grant.Holder.Host] = true
			var response Response
			if grant.Holder == s.Self {
				local := request
				local.KnownKnowledge, err = s.KnowledgeVersion()
				if err == nil {
					response, err = s.Handle(ctx, local)
				}
			} else {
				response, err = s.call(ctx, grant.Holder.Host, request)
			}
			if err != nil {
				return nil, err
			}
			out = append(out, response.Inventory...)
		}
		after, err := s.Store.CausalRouting()
		if err != nil {
			return nil, err
		}
		if digest == after.AuthorityDigest() {
			return out, nil
		}
	}
	return nil, cluster.ErrNotReady
}
