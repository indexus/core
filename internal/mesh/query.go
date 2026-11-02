package mesh

import (
	"context"
	"errors"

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
		if err := ctx.Err(); err != nil {
			return nil, err
		}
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
		changed := false
		for _, grant := range grants {
			if hosts[grant.Holder.Host] {
				continue
			}
			hosts[grant.Holder.Host] = true
			rows, err := s.queryPages(ctx, grant.Holder, request)
			if errors.Is(err, cluster.ErrReadChanged) {
				changed = true
				break
			}
			if err != nil {
				return nil, err
			}
			out = append(out, rows...)
		}
		if changed {
			continue
		}
		after, err := s.Store.CausalRouting()
		if err != nil {
			return nil, err
		}
		if digest == after.AuthorityDigest() {
			return out, nil
		}
	}
	return nil, cluster.ErrReadChanged
}

func (s *Service) queryPages(ctx context.Context, holder causal.Holder, request Request) ([]cluster.DataSnapshot, error) {
	pageRequest := cluster.InventoryPageRequest{}
	if request.Page != nil {
		pageRequest.ByteLimit = request.Page.ByteLimit
	}
	var rows []cluster.DataSnapshot
	var watermark uint64
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		request.Page = &pageRequest
		request.Target = holder
		var response Response
		var err error
		if holder == s.Self {
			request.KnownKnowledge, err = s.KnowledgeVersion()
			if err == nil {
				response, err = s.Handle(ctx, request)
			}
		} else {
			response, err = s.call(ctx, holder.Host, request)
		}
		if err != nil {
			return nil, err
		}
		page := response.Page
		if page == nil || page.Watermark == 0 || !page.Done && page.Next == nil || page.Done && page.Next != nil {
			return nil, cluster.ErrReadChanged
		}
		if pageRequest.After != nil && page.Watermark != watermark {
			return nil, cluster.ErrReadChanged
		}
		watermark = page.Watermark
		for _, snapshot := range response.Inventory {
			if len(rows) > 0 {
				last := &rows[len(rows)-1]
				if last.Zone.Collection == snapshot.Zone.Collection && last.Zone.Location == snapshot.Zone.Location && last.Seq == snapshot.Seq {
					last.Records = append(last.Records, snapshot.Records...)
					continue
				}
			}
			rows = append(rows, snapshot)
		}
		if page.Done {
			return rows, nil
		}
		if page.Next.Watermark != watermark || pageRequest.After != nil && !inventoryCursorAdvances(*pageRequest.After, *page.Next) {
			return nil, cluster.ErrReadChanged
		}
		pageRequest.After = page.Next
	}
}

func inventoryCursorAdvances(previous, next cluster.InventoryCursor) bool {
	if previous.Collection != next.Collection {
		return next.Collection > previous.Collection
	}
	if previous.Location != next.Location {
		return next.Location > previous.Location
	}
	if previous.EndOfZone {
		return false
	}
	if next.EndOfZone {
		return true
	}
	return next.RecordID > previous.RecordID
}
