package zonelog

import (
	"bytes"
	"slices"
	"strings"
)

// Reader is the read surface shared by a live Store and a point-in-time Snapshot.
type Reader interface {
	Seq() uint64
	Get(collection, location, id string) (Record, bool, error)
	ScanWith(collection, zone string, after *Record, load func(Record) bool, visit func(Record, int) bool) error
	Collections() []string
}

// Snapshot is an isolated MVCC read view of a Store at a fixed committed seq.
// Concurrent Apply/fsync commits and background flushes/merges never mutate
// what an open Snapshot sees, and reads on a Snapshot never block fsync.
// Call Close when done so replaced segments and superseded memtable versions
// can be reclaimed.
type Snapshot struct {
	s      *Store
	seq    uint64
	mem    *skiplist
	imm    *skiplist
	segs   []*segment
	cols   int // prefix length of s.colNames present at snapshot time
	closed bool
}

// Snapshot pins the current committed version of s for consistent reads.
// Uses s.mu.RLock() so concurrent snapshots, readers, and Children() scans
// run in parallel without turning reads into exclusive writers on s.mu.
func (s *Store) Snapshot() *Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	seq := s.visible
	s.snapMu.Lock()
	s.snapshots = append(s.snapshots, seq)
	s.snapMu.Unlock()
	return &Snapshot{
		s:    s,
		seq:  seq,
		mem:  s.mem,
		imm:  s.imm,
		segs: slices.Clone(s.segs),
		cols: len(s.colNames),
	}
}

// retiredSeg is a merged-away segment kept open until every snapshot with
// seq <= retiredAt has closed. Any snapshot opened at seq > retiredAt already
// sees the replacement segment and can never touch seg.
type retiredSeg struct {
	seg       *segment
	retiredAt uint64
}

// hasReclaimableLocked reports whether any retiredSeg can be safely closed.
// snapMu must be held.
func (s *Store) hasReclaimableLocked() bool {
	if len(s.retiredSegs) == 0 {
		return false
	}
	if len(s.snapshots) == 0 {
		return true
	}
	oldest := s.snapshots[0]
	for _, r := range s.retiredSegs {
		if r.retiredAt < oldest {
			return true
		}
	}
	return false
}

// takeReclaimableLocked removes and returns all retired segments unreachable by
// any active snapshot. snapMu must be held.
func (s *Store) takeReclaimableLocked() []*segment {
	if len(s.retiredSegs) == 0 {
		return nil
	}
	if len(s.snapshots) == 0 {
		out := make([]*segment, len(s.retiredSegs))
		for i, r := range s.retiredSegs {
			out[i] = r.seg
		}
		s.retiredSegs = nil
		return out
	}
	oldest := s.snapshots[0]
	var out []*segment
	kept := s.retiredSegs[:0]
	for _, r := range s.retiredSegs {
		if r.retiredAt < oldest {
			out = append(out, r.seg)
		} else {
			kept = append(kept, r)
		}
	}
	s.retiredSegs = kept
	return out
}

// Close releases the snapshot and reclaims any retired segments unreachable by
// older active snapshots. The common path never acquires s.mu.
func (sn *Snapshot) Close() {
	if sn == nil || sn.s == nil {
		return
	}
	s := sn.s
	s.snapMu.Lock()
	if sn.closed {
		s.snapMu.Unlock()
		return
	}
	sn.closed = true
	if i := slices.Index(s.snapshots, sn.seq); i >= 0 {
		s.snapshots = slices.Delete(s.snapshots, i, i+1)
	}
	reclaim := s.hasReclaimableLocked()
	s.snapMu.Unlock()
	if !reclaim {
		return
	}
	// Preserve lock order s.mu -> s.snapMu and re-check under both locks.
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapMu.Lock()
	retired := s.takeReclaimableLocked()
	s.snapMu.Unlock()
	if len(retired) == 0 {
		return
	}
	for _, old := range retired {
		old.f.Close()
		s.fs.Remove(segName(old.id))
	}
	if err := s.dropPayloadFiles(); err != nil && s.err == nil {
		s.err = err
	}
}

func (sn *Snapshot) Seq() uint64 { return sn.seq }

// sliceIter walks a pre-copied slice of memtable rows outside s.mu.
type sliceIter struct {
	rows []*row
	i    int
}

func (it *sliceIter) row() *row {
	if it.i >= len(it.rows) {
		return nil
	}
	return it.rows[it.i]
}

func (it *sliceIter) next() error {
	it.i++
	return nil
}

func (sn *Snapshot) Get(collection, location, id string) (Record, bool, error) {
	s := sn.s
	s.mu.RLock()
	col, ok := s.cols[collection]
	if !ok {
		s.mu.RUnlock()
		return Record{}, false, nil
	}
	key, err := makeKey(col, location, id)
	if err != nil {
		s.mu.RUnlock()
		return Record{}, false, err
	}
	r := sn.mem.get(key).at(sn.seq)
	s.mu.RUnlock()

	if r == nil {
		if r = sn.imm.get(key).at(sn.seq); r == nil {
			for i := len(sn.segs) - 1; i >= 0; i-- {
				if r, err = sn.segs[i].get(s.cache, key); r != nil || err != nil {
					break
				}
			}
		}
	}
	if err != nil || r == nil || !r.live() {
		return Record{}, false, err
	}
	if err := s.payload(r); err != nil {
		return Record{}, true, err
	}
	return recordWithCollection(collection, r), true, nil
}

func (sn *Snapshot) ScanWith(collection, zone string, after *Record, load func(Record) bool, visit func(Record, int) bool) error {
	s := sn.s
	s.mu.RLock()
	col, ok := s.cols[collection]
	if !ok {
		s.mu.RUnlock()
		return nil
	}
	lo, hi, err := zoneRange(col, zone)
	if err != nil {
		s.mu.RUnlock()
		return err
	}
	if after != nil {
		if lo, err = makeKey(col, after.Location, after.ID); err != nil {
			s.mu.RUnlock()
			return err
		}
		lo = append(lo, 0)
	}
	// Snapshot visible rows from the mutable memtable in RAM under RLock, then
	// release s.mu before touching immutable imm and disk segments.
	var memRows []*row
	for it := sn.mem.from(lo, sn.seq); it.row() != nil && bytes.Compare(it.row().key, hi) < 0; _ = it.next() {
		memRows = append(memRows, it.row())
	}
	s.mu.RUnlock()

	srcs := []iter{&sliceIter{rows: memRows}}
	if sn.imm != nil {
		srcs = append(srcs, sn.imm.from(lo, sn.seq))
	}
	for i := len(sn.segs) - 1; i >= 0; i-- {
		at, err := sn.segs[i].seek(s.cache, lo)
		if err != nil {
			return err
		}
		it, err := sn.segs[i].from(s.cache, at)
		if err != nil {
			return err
		}
		srcs = append(srcs, it)
	}
	return eachKey(srcs, func(real, _ []*row) (bool, error) {
		switch {
		case len(real) == 0 || !real[0].live() && bytes.Compare(real[0].key, hi) < 0:
			return true, nil
		case bytes.Compare(real[0].key, hi) >= 0:
			return false, nil
		}
		r := real[0]
		size := len(r.payload)
		if r.payload == nil {
			size = int(r.vlen)
		}
		out := recordWithCollection(collection, r)
		if load(out) {
			if err := s.payload(r); err != nil {
				return false, err
			}
			out.Payload = r.payload
		} else {
			out.Payload = nil
		}
		return visit(out, size), nil
	})
}

func (sn *Snapshot) Collections() []string {
	s := sn.s
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []string
	limit := min(sn.cols, len(s.colNames))
	for _, name := range s.colNames[:limit] {
		if !strings.HasPrefix(name, "\x00") {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}
