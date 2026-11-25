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
		m, err := s.Membership()
		if err != nil {
			return nil, err
		}
		region := tree.Region{}
		if request.Kind == KindInventoryPrefix {
			region = tree.PrefixRegion(request.Zone)
		}
		view := m.Current()
		var initial, other []causal.Endpoint
		local, e := s.Store.Rights(region)
		if e != nil {
			return nil, e
		}
		if len(local) > 0 {
			initial = append(initial, s.Self)
		}
		for _, member := range m.Export().Members {
			if member.Retired {
				continue
			}
			cell, e := tree.Cell(view, member.VNode.Name)
			if e != nil {
				return nil, e
			}
			if _, ok := cell.Intersect(region); ok {
				initial = append(initial, member.Endpoint)
			} else {
				other = append(other, member.Endpoint)
			}
		}
		var budget *queryBudget
		if maxRecords > 0 {
			budget = &queryBudget{maxRecords: maxRecords, maxBytes: maxBytes}
		}
		rows, err := s.queryCoverage(ctx, initial, other, region, request, budget)
		if errors.Is(err, storage.ErrReadChanged) {
			continue
		}
		return rows, err
	}
	return nil, storage.ErrReadChanged
}

func (s *Service) queryHolders(ctx context.Context, holders []causal.Endpoint, r Request) ([]storage.Snapshot, error) {
	return s.queryHoldersBudget(ctx, holders, r, nil)
}
func (s *Service) queryHoldersBudget(ctx context.Context, holders []causal.Endpoint, r Request, b *queryBudget) ([]storage.Snapshot, error) {
	region := tree.Region{}
	if r.Kind == KindInventoryPrefix {
		region = tree.PrefixRegion(r.Zone)
	}
	return s.queryCoverage(ctx, holders, nil, region, r, b)
}

type inventoryResult struct {
	rows     []storage.Snapshot
	refs     []storage.RegionReferral
	coverage []tree.Region
	err      error
}

// Expected XOR cells choose the first probes. Actual durable coverage and all
// mandatory successor/source referrals decide completeness, including empty
// address space. Unknown scope is never silently interpreted as an empty set.
func (s *Service) queryCoverage(ctx context.Context, initial, other []causal.Endpoint, region tree.Region, r Request, b *queryBudget) ([]storage.Snapshot, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	asked := map[causal.Endpoint]bool{}
	failed := map[causal.Endpoint]error{}
	var parts [][]storage.Snapshot
	var coverage []tree.Region
	var mandatory []storage.RegionReferral
	var hintFailures []error
	for len(initial) > 0 {
		batch := initial[:min(4, len(initial))]
		initial = initial[len(batch):]
		results := make([]inventoryResult, len(batch))
		var wg sync.WaitGroup
		for i, to := range batch {
			if asked[to] {
				if err := failed[to]; err != nil {
					return nil, err
				}
				continue
			}
			asked[to] = true
			wg.Go(func() {
				results[i].rows, results[i].refs, results[i].coverage, results[i].err = s.queryPages(ctx, to, r, b, false)
			})
		}
		wg.Wait()
		for i, result := range results {
			if result.err != nil {
				failed[batch[i]] = result.err
			}
			if result.err != nil {
				if errors.Is(result.err, storage.ErrReadChanged) || errors.Is(result.err, ErrQueryBudget) {
					return nil, result.err
				}
				hintFailures = append(hintFailures, result.err)
				continue
			}
			parts = append(parts, result.rows)
			coverage = append(coverage, result.coverage...)
			mandatory = append(mandatory, result.refs...)
		}
	}
	for {
		for len(mandatory) > 0 {
			ref := mandatory[0]
			mandatory = mandatory[1:]
			if _, intersects := ref.Region.Intersect(region); !intersects {
				continue
			}
			to := ref.Endpoint
			if !to.Valid() {
				return nil, causal.ErrConflict
			}
			if asked[to] {
				if err := failed[to]; err != nil {
					return nil, err
				}
				continue
			}
			asked[to] = true
			rows, refs, covered, err := s.queryPages(ctx, to, r, b, true)
			if err != nil {
				return nil, err
			}
			parts = append(parts, rows)
			coverage = append(coverage, covered...)
			mandatory = append(mandatory, refs...)
		}
		if tree.CoversRegions(region, coverage) {
			break
		}
		var next causal.Endpoint
		for len(other) > 0 {
			next, other = other[0], other[1:]
			if !asked[next] {
				break
			}
			next = causal.Endpoint{}
		}
		if !next.Valid() {
			return nil, errors.Join(append(hintFailures, storage.ErrNotReady)...)
		}
		asked[next] = true
		rows, refs, covered, err := s.queryPages(ctx, next, r, b, false)
		if err != nil {
			failed[next] = err
			if errors.Is(err, storage.ErrReadChanged) || errors.Is(err, ErrQueryBudget) {
				return nil, err
			}
			hintFailures = append(hintFailures, err)
			continue
		}
		parts = append(parts, rows)
		coverage = append(coverage, covered...)
		mandatory = append(mandatory, refs...)
	}
	var out []storage.Snapshot
	at := map[string]int{}
	for _, rows := range parts {
		for _, snap := range rows {
			key := zoneKey(snap)
			if i, ok := at[key]; ok {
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

func (s *Service) queryPages(ctx context.Context, holder causal.Endpoint, r Request, b *queryBudget, _ bool) ([]storage.Snapshot, []storage.RegionReferral, []tree.Region, error) {
	pageRequest := storage.InventoryPageRequest{}
	if r.Page != nil {
		pageRequest.ByteLimit = r.Page.ByteLimit
		pageRequest.MetricsOnly = r.Page.MetricsOnly
	}
	var refs []storage.RegionReferral
	var coverage []tree.Region
	var rows []storage.Snapshot
	var watermark uint64
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, nil, err
		}
		r.Page = &pageRequest
		r.Target = holder
		var response Response
		var err error
		if holder.Owner == s.Self.Owner {
			response, err = s.Handle(ctx, r)
		} else {
			response, err = s.call(ctx, holder.Host, r)
		}
		if err != nil {
			return nil, nil, nil, err
		}
		if err = b.accept(response.Inventory); err != nil {
			return nil, nil, nil, err
		}

		page := response.Page
		if page == nil || page.Watermark == 0 || !page.Done && page.Next == nil || page.Done && page.Next != nil {
			return nil, nil, nil, storage.ErrReadChanged
		}
		if pageRequest.After != nil && page.Watermark != watermark {
			return nil, nil, nil, storage.ErrReadChanged
		}
		watermark = page.Watermark
		refs = append(refs, page.Referrals...)
		coverage = append(coverage, page.Coverage...)
		for _, snap := range response.Inventory {
			if len(rows) > 0 {
				last := &rows[len(rows)-1]
				if last.Zone == snap.Zone && last.Seq == snap.Seq {
					last.Records = append(last.Records, snap.Records...)
					continue
				}
			}
			rows = append(rows, snap)
		}
		if page.Done {
			return rows, refs, coverage, nil
		}
		if page.Next.Watermark != watermark || pageRequest.After != nil && !inventoryCursorAdvances(*pageRequest.After, *page.Next) {
			return nil, nil, nil, storage.ErrReadChanged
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
