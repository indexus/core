package indexus

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/indexus/go-indexus-core/internal/tree"
	"github.com/indexus/go-indexus-core/internal/wire"
)

func (n *Node) remote(c Contact) bool {
	return c != nil && c.Name() != n.Name() && contactDialable(c)
}

func (n *Node) RoutingHint(clientKey []byte) Contact {
	if len(clientKey) == 0 {
		return nil
	}
	best := FromSlice(n.ID())
	key := FromSlice(clientKey)
	var hint Contact
	for _, c := range n.traverseRegistered(false) {
		if !n.remote(c) || !contactDialable(c) {
			continue
		}
		cand := FromSlice(c.ID())
		if hint == nil || tree.XORCompare(key, cand, best) < 0 {
			best = cand
			hint = c
		}
	}
	return hint
}

func (n *Node) Get(collection, location string, deep bool, via Visited, refresh bool) (Contact, *Set, error) {
	return n.GetSetContext(context.Background(), collection, location, deep, via, refresh)
}

// GetSetContext shares one admission budget with every other read on this node.
func (n *Node) GetSetContext(ctx context.Context, collection, location string, deep bool, via Visited, refresh bool) (Contact, *Set, error) {
	if n.mesh == nil {
		return nil, nil, ErrNotReady
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	select {
	case n.mesh.readSlots <- struct{}{}:
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
	defer func() { <-n.mesh.readSlots }()
	contact, set, err := n.meshGet(ctx, collection, location, deep || refresh, refresh)
	if err == nil && set != nil {
		n.mesh.reads.put(Key{Collection: collection, Location: location}, set, time.Now())
	}
	return contact, set, err
}

func (n *Node) GetAggregates(collection string, locations []string) (map[string]*Abelian, error) {
	if n.mesh == nil {
		return nil, ErrNotReady
	}
	out := make(map[string]*Abelian, len(locations))
	snapshot, err := n.mesh.service.Store.CausalRouting()
	if err != nil {
		return nil, err
	}
	view := snapshot.Current()
	if !view.HasName(n.Name()) {
		return out, nil
	}
	placement, err := snapshot.Placement(n.Name())
	if err != nil {
		return nil, err
	}
	if placement.Storage != n.mesh.service.Self.Storage {
		return out, nil
	}
	for _, location := range locations {
		location = strings.TrimSpace(location)
		if location == "" {
			continue
		}
		zone, err := NewZoneKey(collection, location)
		if err != nil {
			return nil, err
		}
		owner, _ := view.OwnerName(zone.ID)
		if owner != n.Name() {
			continue
		}
		if n.mesh.summary.ReadyFor(collection, location) {
			out[location] = n.mesh.summary.Owned(collection, location)
		} else {
			_, set, err := n.meshGet(context.Background(), collection, location, true, true)
			if err != nil {
				return nil, err
			}
			if set == nil {
				return nil, ErrNotReady
			}
			out[location] = set.Abelian()
		}
	}
	return out, nil
}

const batchParallelism = 8

// GetSetsBlockContext serves a read of /sets as one IXB2 body, the only
// /sets encoding, to a client or a peer: with options set, one explicit read
// policy for every location (a failed location fails the batch). Its metrics
// are as wide as width says; columns, when set, selects which (wire.EncodeSetsBlockColumns).
func (n *Node) GetSetsBlockContext(parent context.Context, collection string, locations []string, deep bool, via Visited, refresh bool, options *ReadOptions, width wire.SetsBlockMetrics, columns []int) ([]byte, error) {
	if options != nil {
		if err := options.validate(); err != nil {
			return nil, err
		}
		deep, via, refresh = true, nil, true
	}
	resolved, locations, redirects, err := n.resolveSets(parent, collection, locations, deep, via, refresh, true, options)
	if err != nil {
		return nil, err
	}
	body, err := wire.EncodeSetsBlockColumns(resolved, locations, wire.SetsPrecision, redirects, width, columns)
	if err != nil {
		return nil, err
	}
	if err := parent.Err(); err != nil {
		return nil, err
	}
	return body, nil
}

// resolveSets reads every unique location through the mesh, merging what
// peers answer, and collects owner redirects when the client navigates itself.
func (n *Node) resolveSets(parent context.Context, collection string, locations []string, deep bool, via Visited, refresh bool, withRedirects bool, options *ReadOptions) (map[string]*Set, []string, []wire.SetsRedirect, error) {
	if n.mesh == nil {
		return nil, nil, nil, ErrNotReady
	}
	if err := parent.Err(); err != nil {
		return nil, nil, nil, err
	}
	if len(locations) > wire.MaxReadLocations {
		return nil, nil, nil, fmt.Errorf("read batch exceeds %d locations", wire.MaxReadLocations)
	}
	unique := make([]string, 0, len(locations))
	seen := make(map[string]bool, len(locations))
	for _, loc := range locations {
		loc = strings.TrimSpace(loc)
		if loc != "" && !seen[loc] {
			seen[loc] = true
			unique = append(unique, loc)
		}
	}
	locations = unique
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	resolved := make(map[string]*Set, len(locations))
	var redirects []wire.SetsRedirect
	var firstErr error
	var fail sync.Once
	var mu sync.Mutex
	var wg sync.WaitGroup
	jobs := make(chan string)
	for range min(batchParallelism, len(locations)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for loc := range jobs {
				var contact Contact
				var set *Set
				var err error
				if options == nil {
					contact, set, err = n.GetSetContext(ctx, collection, loc, deep, via, refresh)
				} else {
					var result ReadResult
					result, err = n.ReadContext(ctx, collection, loc, *options)
					contact, set = result.Contact, result.Set
				}
				if err != nil {
					fail.Do(func() { firstErr = err; cancel() })
					return
				}
				mu.Lock()
				if set != nil {
					resolved[loc] = set
				} else {
					remote := n.remote(contact)
					if contact != nil && contact != n && contactDialable(contact) {
						remote = true
					}
					if withRedirects && remote && contact != nil {
						redirects = append(redirects, wire.SetsRedirect{Location: loc, Name: contact.Name(), IP: contact.IP(), Port: contact.Port()})
					}
				}
				mu.Unlock()
			}
		}()
	}
dispatch:
	for _, loc := range locations {
		loc = strings.TrimSpace(loc)
		if loc == "" {
			continue
		}
		select {
		case jobs <- loc:
		case <-ctx.Done():
			break dispatch
		}
	}
	close(jobs)
	wg.Wait()
	if firstErr != nil {
		return nil, nil, nil, firstErr
	}
	if err := parent.Err(); err != nil {
		return nil, nil, nil, err
	}
	return resolved, locations, redirects, nil
}
