package indexus

import (
	"strings"
	"sync"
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
		if hint == nil || XORCompare(key, cand, best) < 0 {
			best = cand
			hint = c
		}
	}
	return hint
}

func (n *Node) Get(collection, location string, deep bool, via Visited, refresh bool) (Contact, *Set, error) {
	if n.mesh == nil {
		return nil, nil, ErrNotReady
	}
	return n.meshGet(collection, location, deep || refresh, refresh)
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
	placement, _, err := snapshot.Placement(n.Name())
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
		out[location] = n.summaryOwned(collection, location)
	}
	return out, nil
}

const batchParallelism = 8

func (n *Node) GetMultiple(collection string, locations []string, precision int, properties []func(*Abelian) int, deep bool, via Visited, refresh bool, envelope bool) ([]byte, error) {
	if n.mesh == nil {
		return nil, ErrNotReady
	}
	resolved := make(map[string]*Set, len(locations))
	var redirects []SetsRedirect

	var mu sync.Mutex
	var wg sync.WaitGroup
	slots := make(chan struct{}, batchParallelism)

	for _, loc := range locations {
		loc = strings.TrimSpace(loc)
		if loc == "" {
			continue
		}
		wg.Add(1)
		slots <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-slots }()

			contact, set, err := n.Get(collection, loc, deep, via, refresh)
			if err != nil {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if set != nil {
				resolved[loc] = set
				return
			}
			remote := n.remote(contact)
			// A MOVE keeps the vnode name. A contact for the new physical host
			// is still a redirect, even though its logical name equals ours.
			if n.mesh != nil && contact != nil && contact != n && contactDialable(contact) {
				remote = true
			}
			if !envelope || contact == nil || !remote {
				return
			}
			redirects = append(redirects, SetsRedirect{
				Location: loc,
				Name:     contact.Name(),
				IP:       contact.IP(),
				Port:     contact.Port(),
			})
		}()
	}
	wg.Wait()

	body, err := EncodeSets(resolved, locations, precision, properties)
	if err != nil {
		return nil, err
	}
	if !envelope {
		return body, nil
	}
	return EncodeSetsEnvelope(body, redirects), nil
}
