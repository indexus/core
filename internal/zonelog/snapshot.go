package zonelog

import (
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

// Close releases the snapshot and reclaims any retired segments once no
// snapshots remain open. The common path never acquires s.mu.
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
	reclaim := len(s.snapshots) == 0 && len(s.retiredSegs) > 0
	s.snapMu.Unlock()
	if !reclaim {
		return
	}
	// Rare slow path: preserve lock order s.mu -> s.snapMu and re-check.
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapMu.Lock()
	var retired []*segment
	if len(s.snapshots) == 0 && len(s.retiredSegs) > 0 {
		retired = s.retiredSegs
		s.retiredSegs = nil
	}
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

func (sn *Snapshot) Get(collection, location, id string) (Record, bool, error) {
	s := sn.s
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.getAt(sn.mem, sn.imm, sn.segs, collection, location, id, sn.seq)
}

func (sn *Snapshot) ScanWith(collection, zone string, after *Record, load func(Record) bool, visit func(Record, int) bool) error {
	s := sn.s
	s.mu.RLock()
	defer s.mu.RUnlock()
	col, ok := s.cols[collection]
	lo, hi, err := zoneRange(col, zone)
	if err != nil || !ok {
		return err
	}
	if after != nil {
		if lo, err = makeKey(col, after.Location, after.ID); err != nil {
			return err
		}
		lo = append(lo, 0)
	}
	return s.scanAt(sn.mem, sn.imm, sn.segs, sn.seq, lo, hi, func(r *row) (bool, error) {
		size := len(r.payload)
		if r.payload == nil {
			size = int(r.vlen)
		}
		out := s.record(r)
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
