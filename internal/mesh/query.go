package mesh

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

const KindInventoryPrefix = "inventory-prefix"

// QueryPrefix asks each disk to filter by collection and canonical path before
// decoding or sending rows. The owner of a parent does not necessarily own its
// descendants, so the read is not narrowed to the parent's route; it is
// narrowed to the prefix's XOR subtree, which holds every descendant
// (PREFIX-1).
func (s *Service) QueryPrefix(ctx context.Context, collection, prefix string) ([]storage.Snapshot, error) {
	zone, err := tree.NewZoneKey(collection, prefix)
	if err != nil {
		return nil, err
	}
	return s.query(ctx, Request{Kind: KindInventoryPrefix, Zone: zone})
}

// QueryPrefixMetrics preserves authoritative coverage without opaque payloads.
func (s *Service) QueryPrefixMetrics(ctx context.Context, collection, prefix string) ([]storage.Snapshot, error) {
	zone, err := tree.NewZoneKey(collection, prefix)
	if err != nil {
		return nil, err
	}
	return s.query(ctx, Request{Kind: KindInventoryPrefix, Zone: zone, Page: &storage.InventoryPageRequest{MetricsOnly: true}})
}

// QueryPrefixLimited bounds retained user records across all holders and pages.
// The budget is shared by the fan-out; overflow discards the whole read.
func (s *Service) QueryPrefixLimited(ctx context.Context, collection, prefix string, records, bytes int) ([]storage.Snapshot, error) {
	zone, err := tree.NewZoneKey(collection, prefix)
	if err != nil {
		return nil, err
	}
	if records < 1 || bytes < 1 {
		return nil, fmt.Errorf("invalid inventory budget")
	}
	return s.queryLimited(ctx, Request{Kind: KindInventoryPrefix, Zone: zone}, records, bytes)
}

var ErrQueryBudget = errors.New("inventory record or byte budget exceeded")

type queryBudget struct {
	mu                                   sync.Mutex
	records, bytes, maxRecords, maxBytes int
}

func (b *queryBudget) accept(rows []storage.Snapshot) error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, snap := range rows {
		b.bytes += len(snap.Zone.Collection) + len(snap.Zone.Location) + 128
		for _, row := range snap.Records {
			if !row.Deleted {
				b.records++
			}
			b.bytes += len(row.Payload) + len(row.Collection) + len(row.Location) + len(row.ID) + len(row.Metrics)*8 + 128
			if b.records > b.maxRecords || b.bytes > b.maxBytes {
				return ErrQueryBudget
			}
		}
	}
	if b.bytes > b.maxBytes {
		return ErrQueryBudget
	}
	return nil
}

func (s *Service) query(ctx context.Context, request Request) ([]storage.Snapshot, error) {
	return s.queryLimited(ctx, request, 0, 0)
}
func (s *Service) queryLimited(ctx context.Context, request Request, maxRecords, maxBytes int) ([]storage.Snapshot, error) {
	for attempt := 0; attempt < 8; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		before, err := s.Store.CausalRouting()
		if err != nil {
			return nil, err
		}
		// A prefix read asks only the holders of the prefix's XOR subtree
		// (PREFIX-1): one host for a full-length location instead of all.
		region := tree.Region{}
		if request.Kind == KindInventoryPrefix {
			region = tree.PrefixRegion(request.Zone)
		}
		holders, err := before.QueryHolders(region)
		if err != nil {
			return nil, err
		}
		digest := before.AuthorityDigest()
		var budget *queryBudget
		if maxRecords > 0 {
			budget = &queryBudget{maxRecords: maxRecords, maxBytes: maxBytes}
		}
		out, err := s.queryHoldersBudget(ctx, holders, request, budget)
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
	return s.queryHoldersBudget(ctx, holders, request, nil)
}
func (s *Service) queryHoldersBudget(ctx context.Context, holders []causal.Holder, request Request, budget *queryBudget) ([]storage.Snapshot, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	rows := make([][]storage.Snapshot, len(holders))
	receivers := make([][]causal.Holder, len(holders))
	jobs := make(chan int)
	var wait sync.WaitGroup
	var first error
	var once sync.Once
	for range min(4, len(holders)) {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for i := range jobs {
				result, to, err := s.queryPages(ctx, holders[i], request, budget, false)
				if err != nil {
					once.Do(func() { first = err; cancel() })
					return
				}
				rows[i], receivers[i] = result, to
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
	// Open transfers name point receivers; completed transfers name durable
	// successors. Follow the entire chain, including a successor initially
	// asked as a regular holder (it may have forwarded that read to its source).
	// The second, delegated read does not bounce it back to that source.
	asked := map[causal.Holder]bool{}
	var pending []causal.Holder
	for _, list := range receivers {
		pending = append(pending, list...)
	}
	for len(pending) > 0 {
		receiver := pending[0]
		pending = pending[1:]
		if asked[receiver] {
			continue
		}
		if !receiver.Valid() {
			return nil, causal.ErrConflict
		}
		asked[receiver] = true
		result, next, err := s.queryPages(ctx, receiver, request, budget, true)
		if err != nil {
			return nil, err
		}
		rows = append(rows, result)
		pending = append(pending, next...)
	}
	// During a transfer a zone can come from its source and its receiver
	// (storage readableIn): keep one copy, the newer.
	var out []storage.Snapshot
	at := map[string]int{}
	for _, part := range rows {
		for _, snap := range part {
			key := snap.Zone.Collection + "\x00" + snap.Zone.Location
			if i, seen := at[key]; seen {
				if snap.Seq > out[i].Seq {
					out[i] = snap
				}
				continue
			}
			at[key] = len(out)
			out = append(out, snap)
		}
	}
	return out, nil
}

// queryPages reads every page of one holder, and the receivers it named.
// delegated asks a successor for its local readable rows and next referrals.
func (s *Service) queryPages(ctx context.Context, holder causal.Holder, request Request, budget *queryBudget, delegated bool) ([]storage.Snapshot, []causal.Holder, error) {
	pageRequest := storage.InventoryPageRequest{Delegated: delegated}
	if request.Page != nil {
		pageRequest.ByteLimit = request.Page.ByteLimit
		pageRequest.MetricsOnly = request.Page.MetricsOnly
	}
	var receivers []causal.Holder
	var rows []storage.Snapshot
	var watermark uint64
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		request.Page = &pageRequest
		request.Target = holder
		var response Response
		var err error
		if holder == s.Self {
			request.AsyncKnowledge = true
			response, err = s.Handle(ctx, request)
		} else {
			response, err = s.call(ctx, holder.Host, request)
		}
		if err != nil {
			return nil, nil, err
		}
		if err := budget.accept(response.Inventory); err != nil {
			return nil, nil, err
		}
		receivers = append(receivers, response.Referrals...)
		page := response.Page
		if page == nil || page.Watermark == 0 || !page.Done && page.Next == nil || page.Done && page.Next != nil {
			return nil, nil, storage.ErrReadChanged
		}
		if pageRequest.After != nil && page.Watermark != watermark {
			return nil, nil, storage.ErrReadChanged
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
			return rows, receivers, nil
		}
		if page.Next.Watermark != watermark || pageRequest.After != nil && !inventoryCursorAdvances(*pageRequest.After, *page.Next) {
			return nil, nil, storage.ErrReadChanged
		}
		pageRequest.After = page.Next
	}
}

func inventoryCursorAdvances(previous, next storage.InventoryCursor) bool {
	if previous.Collection != next.Collection {
		return next.Collection > previous.Collection
	}
	if previous.Location != next.Location {
		// the store's key order (routing alphabet), not Go's string order
		return storage.CompareLocations(next.Location, previous.Location) > 0
	}
	if previous.EndOfZone {
		return false
	}
	if next.EndOfZone {
		return true
	}
	return next.RecordID > previous.RecordID
}
