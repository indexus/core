package zonelog

import (
	"container/list"
	"sync"
)

// childCache keeps what each segment adds to the 65 spans of a zone's
// children (CHILD-CACHE-1). A segment never changes once written, so its part
// of a Children read is the same at every snapshot that holds it: a read
// only seeks the segments it has not seen yet, then adds up the memtables.
// Without it, valuing the summary seeks 66 bounds in every segment at every
// flush, which grows with the segments and dominated the CPU of busy hosts
// (profiles of 2026-12-02).
type childCache struct {
	mu     sync.Mutex
	limit  int // bytes
	used   int
	byKey  map[childKey]*list.Element
	recent *list.List // front is the most recent
}

type childKey struct {
	seg uint64
	lo  string // the zone's first bound: collection, location and depth
}

// childEntry keeps the spans a segment fills, with their index: a deep zone
// has rows under a few of its children only.
type childEntry struct {
	key   childKey
	parts []childPart
	bytes int
}

type childPart struct {
	at   int
	span span
}

func newChildCache(limit int) *childCache {
	return &childCache{limit: limit, byKey: map[childKey]*list.Element{}, recent: list.New()}
}

// get returns the segment's spans for the zone starting at lo, if kept.
func (c *childCache) get(seg uint64, lo []byte) ([]childPart, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.byKey[childKey{seg, string(lo)}]
	if !ok {
		return nil, false
	}
	c.recent.MoveToFront(e)
	return e.Value.(*childEntry).parts, true
}

// put keeps a copy of spans, its sums and its first and last keys, which
// point into pages the page cache may drop, and returns it.
func (c *childCache) put(seg uint64, lo []byte, spans []span) []childPart {
	e := &childEntry{key: childKey{seg, string(lo)}, bytes: len(lo) + 96}
	for i, a := range spans {
		if a.sum.cols() == 0 && a.first == nil {
			continue
		}
		kept := span{sum: append(sums(nil), a.sum...), first: append([]byte(nil), a.first...), last: append([]byte(nil), a.last...)}
		e.parts = append(e.parts, childPart{at: i, span: kept})
		e.bytes += 8*len(a.sum) + len(a.first) + len(a.last) + 64
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if old, ok := c.byKey[e.key]; ok {
		c.used -= old.Value.(*childEntry).bytes
		c.recent.Remove(old)
	}
	c.byKey[e.key] = c.recent.PushFront(e)
	c.used += e.bytes
	for c.used > c.limit && c.recent.Len() > 1 {
		last := c.recent.Back()
		gone := last.Value.(*childEntry)
		c.recent.Remove(last)
		delete(c.byKey, gone.key)
		c.used -= gone.bytes
	}
	return e.parts
}

// addSpans adds a kept segment's spans into out.
func addSpans(out []span, kept []childPart) {
	for _, part := range kept {
		a := &part.span
		out[part.at].sum.add(a.sum)
		if a.first != nil {
			out[part.at].ends(a.first, a.last)
		}
	}
}
