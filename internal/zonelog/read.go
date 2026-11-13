package zonelog

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
)

// sources returns an iterator per memtable and segment, newest first, each
// placed at the first key not below lo. mu must be held.
func (s *Store) sources(lo []byte) ([]iter, error) {
	srcs := []iter{s.mem.from(lo)}
	if s.imm != nil {
		srcs = append(srcs, s.imm.from(lo))
	}
	for i := len(s.segs) - 1; i >= 0; i-- {
		at, err := s.segs[i].seek(s.cache, lo)
		if err != nil {
			return nil, err
		}
		it, err := s.segs[i].from(s.cache, at, false)
		if err != nil {
			return nil, err
		}
		srcs = append(srcs, it)
	}
	return srcs, nil
}

// Get returns the live record with this id at this location.
func (s *Store) Get(collection, location, id string) (Record, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	col, ok, _ := s.collection(collection, false)
	if !ok {
		return Record{}, false, nil
	}
	key, err := makeKey(col, location, id)
	if err != nil {
		return Record{}, false, err
	}
	r, err := s.lookup(key)
	if err != nil || r == nil || !r.live() {
		return Record{}, false, err
	}
	if r.src != nil {
		err = r.src.payload(r)
	}
	return s.record(r), true, err
}

// Scan calls visit with the live records at or below a zone, in key order,
// until visit returns false. With tombstones set, deleted records are
// visited too: that is what a transfer copies.
func (s *Store) Scan(collection, zone string, tombstones bool, visit func(Record) bool) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	col, ok, _ := s.collection(collection, false)
	if !ok {
		return nil
	}
	return s.scan(col, zone, func(r *row) (bool, error) {
		if !r.live() && !tombstones {
			return true, nil
		}
		if r.src != nil {
			if err := r.src.payload(r); err != nil {
				return false, err
			}
		}
		return visit(s.record(r)), nil
	})
}

func (s *Store) scan(col uint16, zone string, visit func(*row) (bool, error)) error {
	lo, hi, err := zoneRange(col, zone)
	if err != nil {
		return err
	}
	srcs, err := s.sources(lo)
	if err != nil {
		return err
	}
	return eachKey(srcs, func(real, _ []*row) (bool, error) {
		if len(real) == 0 {
			return true, nil
		}
		if bytes.Compare(real[0].key, hi) >= 0 {
			return false, nil
		}
		return visit(real[0])
	})
}

// Sum is the count and the additive sums of a set of records.
type Sum struct {
	Count   int64
	Weight  float64
	Metrics []float64
}

// Children returns the sums a /sets read of a zone needs: [0] is the records
// placed exactly at the zone, [1+c] everything below its child c. They are
// 65 neighbouring key ranges; each source adds its rows of each range, and a
// segment answers whole pages from its index.
func (s *Store) Children(collection, zone string) (out [65]Sum, err error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	col, ok, _ := s.collection(collection, false)
	lo, hi, err := zoneRange(col, zone)
	if err != nil || !ok {
		return out, err
	}
	// Bounds: the zone itself, its 64 children at depth+1, the zone's end.
	depth := int(lo[headLen-1])
	if depth >= locLen*8/6 {
		return out, fmt.Errorf("zonelog: zone %q has no children", zone)
	}
	bounds := [66][]byte{0: lo, 65: hi}
	for c := range 64 {
		b := bytes.Clone(lo)
		at := 6 * depth
		w := uint16(c) << 10 >> (at % 8)
		b[2+at/8] |= byte(w >> 8)
		if at/8+1 < locLen {
			b[2+at/8+1] |= byte(w)
		}
		b[headLen-1] = byte(depth + 1)
		bounds[1+c] = b
	}
	var acc [65]sums
	for _, l := range []*skiplist{s.mem, s.imm} {
		if l == nil {
			continue
		}
		i := 0
		for n := l.seek(lo, nil); n != nil && bytes.Compare(n.r.key, hi) < 0; n = n.next[0] {
			for bytes.Compare(n.r.key, bounds[i+1]) >= 0 {
				i++
			}
			acc[i].addRow(n.r)
			if n.r.old != nil {
				acc[i].addRow(n.r.old)
			}
		}
	}
	for _, g := range s.segs {
		from, err := g.seek(s.cache, lo)
		if err != nil {
			return out, err
		}
		end, err := g.seek(s.cache, hi)
		if err != nil {
			return out, err
		}
		for i := 0; i < 65 && from != end; i++ {
			to := end
			if i < 64 {
				if to, err = g.seek(s.cache, bounds[i+1]); err != nil {
					return out, err
				}
			}
			if err := g.sumRange(s.cache, from, to, &acc[i]); err != nil {
				return out, err
			}
			from = to
		}
	}
	for i, a := range acc {
		if len(a) > 0 {
			out[i] = Sum{Count: int64(a[0]), Weight: a[1], Metrics: a[2:]}
		}
	}
	return out, nil
}

// Export writes the records at or below a zone, tombstones included, as one
// segment (path.seg, path.val) and returns the seq it is exact at. With the
// log after that seq (Since) it is a transfer snapshot.
func (s *Store) Export(collection, zone, path string) (seq uint64, err error) {
	if err := s.sync(^uint64(0)); err != nil {
		return 0, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	col, ok, _ := s.collection(collection, false)
	if !ok {
		return 0, fmt.Errorf("zonelog: unknown collection %q", collection)
	}
	w, err := newSegWriter(path, 0, 0)
	if err != nil {
		return 0, err
	}
	err = s.scan(col, zone, func(r *row) (bool, error) {
		if r.src != nil {
			if err := r.src.payload(r); err != nil {
				return false, err
			}
		}
		return true, w.add(r)
	})
	if err == nil {
		err = w.finish(!s.opt.NoSync)
	}
	return s.seq, err
}

// Ingest installs an exported segment as this store's newest one. The file
// written before the manifest names it is the staged copy; the manifest
// rename is the cut. The zone must be empty here: an install, not a merge.
func (s *Store) Ingest(collection, path string) error {
	in, err := openSegment(path, 0)
	if err != nil {
		return err
	}
	defer in.close(false)
	if err := s.Flush(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	col, _, err := s.collection(collection, true)
	if err != nil {
		return err
	}
	it, err := in.from(s.cache, pos{}, true)
	if err != nil {
		return err
	}
	id := s.nextFile
	s.nextFile++
	w, err := newSegWriter(s.dir, id, in.rows)
	if err != nil {
		return err
	}
	for r := it.row(); r != nil && err == nil; r = it.row() {
		binary.BigEndian.PutUint16(r.key, col)
		if old, _ := s.lookup(r.key); old != nil {
			err = fmt.Errorf("zonelog: ingest over existing records")
		}
		if err == nil {
			err = w.add(r)
		}
		if err == nil {
			err = it.next()
		}
	}
	if err == nil {
		err = w.finish(!s.opt.NoSync)
	}
	if err != nil {
		return err
	}
	g, err := openSegment(s.dir, id)
	if err != nil {
		return err
	}
	s.segs = append(s.segs, g)
	return s.writeManifest()
}

// Since replays, in order, the mutations of a zone with a seq above after
// that the log still holds. It reports false when the log no longer reaches
// back to after+1: the caller then exports the zone again.
func (s *Store) Since(collection, zone string, after uint64, visit func(request string, r Record)) (bool, error) {
	if err := s.sync(^uint64(0)); err != nil {
		return false, err
	}
	s.syncMu.Lock()
	defer s.syncMu.Unlock()
	s.mu.RLock()
	defer s.mu.RUnlock()
	col, _, _ := s.collection(collection, false)
	lo, hi, err := zoneRange(col, zone)
	if err != nil || len(s.logs) == 0 || s.logs[0].first > after+1 {
		return false, err
	}
	for _, lf := range s.logs {
		if lf.last <= after {
			continue
		}
		raw, err := os.ReadFile(lf.path)
		if err != nil {
			return false, err
		}
		for b := raw[:lf.size]; len(b) >= 8; {
			n := int(binary.LittleEndian.Uint32(b))
			_, err := s.readFrame(b[8:8+n], func(seq uint64, request []byte, r *row) error {
				if seq > after && bytes.Compare(r.key, lo) >= 0 && bytes.Compare(r.key, hi) < 0 {
					visit(string(request), s.record(r))
				}
				return nil
			})
			if err != nil {
				return false, err
			}
			b = b[8+n:]
		}
	}
	return true, nil
}
