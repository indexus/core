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
func (s *Store) Snapshot() *Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	seq := s.visible
	s.snapshots = append(s.snapshots, seq)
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
// snapshots remain open.
func (sn *Snapshot) Close() {
	if sn == nil || sn.s == nil {
		return
	}
	s := sn.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if sn.closed {
		return
	}
	sn.closed = true
	if i := slices.Index(s.snapshots, sn.seq); i >= 0 {
		s.snapshots = slices.Delete(s.snapshots, i, i+1)
	}
	if len(s.snapshots) == 0 && len(s.retiredSegs) > 0 {
		for _, old := range s.retiredSegs {
			old.f.Close()
			s.fs.Remove(segName(old.id))
		}
		s.retiredSegs = nil
		if err := s.dropPayloadFiles(); err != nil && s.err == nil {
			s.err = err
		}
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
