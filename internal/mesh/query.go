package mesh

import (
	"context"
	"errors"
	"sync"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/storage"
)

const KindInventoryPrefix = "inventory-prefix"

// QueryPrefix visits the same authority coverage as Query, but asks each disk
// to filter by collection and canonical path before decoding or sending rows.
// The owner of a parent does not necessarily own its descendants, so narrowing
// this list to the parent's route would falsely present a partial result.
func (s *Service) QueryPrefix(ctx context.Context, collection, prefix string) ([]storage.Snapshot, error) {
	zone, err := protocol.NewZoneKey(collection, prefix)
	if err != nil {
		return nil, err
	}
	return s.query(ctx, Request{Kind: KindInventoryPrefix, Zone: zone})
}

func (s *Service) query(ctx context.Context, request Request) ([]storage.Snapshot, error) {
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
		var holders []causal.Holder
		for _, grant := range grants {
			if !hosts[grant.Holder.Host] {
				hosts[grant.Holder.Host] = true
				holders = append(holders, grant.Holder)
			}
		}
		out, err := s.queryHolders(ctx, holders, request)
		if errors.Is(err, storage.ErrReadChanged) {
			continue
		}
		if err != nil {
			return nil, err
		}

		after, err := s.Store.CausalRouting()
		if err != nil {
			return nil, err
		}
		if digest == after.AuthorityDigest() {
			return out, nil
		}
	}
	return nil, storage.ErrReadChanged
}

// queryHolders overlaps independent host scans, with a fixed fan-out. Results
// retain grant order; one failed host discards the complete attempt. A child
// context stops sibling work without hiding the original failure.
func (s *Service) queryHolders(ctx context.Context, holders []causal.Holder, request Request) ([]storage.Snapshot, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	rows := make([][]storage.Snapshot, len(holders))
	jobs := make(chan int)
	var wait sync.WaitGroup
	var first error
	var once sync.Once
	for range min(4, len(holders)) {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for i := range jobs {
				result, err := s.queryPages(ctx, holders[i], request)
				if err != nil {
					once.Do(func() { first = err; cancel() })
					return
				}
				rows[i] = result
			}
		}()
	}
dispatch:
	for i := range holders {
		select {
		case jobs <- i:
		case <-ctx.Done():
			break dispatch
		}
	}
	close(jobs)
	wait.Wait()
	if first != nil {
		return nil, first
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []storage.Snapshot
	for _, part := range rows {
		out = append(out, part...)
	}
	return out, nil
}

func (s *Service) queryPages(ctx context.Context, holder causal.Holder, request Request) ([]storage.Snapshot, error) {
	pageRequest := storage.InventoryPageRequest{}
	if request.Page != nil {
		pageRequest.ByteLimit = request.Page.ByteLimit
	}
	var rows []storage.Snapshot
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
			return nil, storage.ErrReadChanged
		}
		if pageRequest.After != nil && page.Watermark != watermark {
			return nil, storage.ErrReadChanged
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
			return nil, storage.ErrReadChanged
		}
		pageRequest.After = page.Next
	}
}

func inventoryCursorAdvances(previous, next storage.InventoryCursor) bool {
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
