package main

import (
	"math/bits"
	"sync"

	"github.com/indexus/go-indexus-core/indexus"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// routes is what a loader in route=direct mode learned of where keys are
// written: cells of the key space and their owner's address, from the
// X-Indexus-Owner headers of relayed writes. A key goes to the owner of the
// most specific cell holding its zone ID, or through any entry when none
// does. A cell learned replaces every cell it overlaps: after a split the
// smaller cell, after a fold the larger one, is the current one. A stale
// route only costs a relay, which answers with the current one.
type routes struct {
	mu    sync.RWMutex
	cells []route
}

type route struct {
	cell  tree.Region
	owner string
	bits  int
}

// owner is the address to write a key of zone id to, if one is known.
func (r *routes) owner(id tree.ID) (string, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	best, found := -1, ""
	for _, c := range r.cells {
		if c.bits > best && c.cell.Contains(id) {
			best, found = c.bits, c.owner
		}
	}
	return found, best >= 0
}

// learn records the route a write's answer gave; malformed ones are ignored.
func (r *routes) learn(owner, cell string) {
	region, err := indexus.DecodeCell(cell)
	if owner == "" || err != nil {
		return
	}
	n := 0
	for _, b := range region.Mask {
		n += bits.OnesCount8(b)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	kept := r.cells[:0]
	for _, c := range r.cells {
		if _, overlap := c.cell.Intersect(region); !overlap {
			kept = append(kept, c)
		}
	}
	r.cells = append(kept, route{cell: region, owner: owner, bits: n})
}

// forget drops the routes to an owner that did not answer.
func (r *routes) forget(owner string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	kept := r.cells[:0]
	for _, c := range r.cells {
		if c.owner != owner {
			kept = append(kept, c)
		}
	}
	r.cells = kept
}

func (r *routes) count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.cells)
}
