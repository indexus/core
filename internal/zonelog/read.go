package zonelog

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
)

// sources returns an iterator per memtable and segment, newest first, each
// placed at the first key not below lo. mu must be held.
func (s *Store) sources(lo []byte) ([]iter, error) {
	srcs := []iter{s.mem.from(lo, s.visible)}
	if s.imm != nil {
		srcs = append(srcs, s.imm.from(lo, s.visible))
	}
	for i := len(s.segs) - 1; i >= 0; i-- {
		at, err := s.segs[i].seek(s.cache, lo)
		if err != nil {
			return nil, err
		}
		it, err := s.segs[i].from(s.cache, at)
		if err != nil {
			return nil, err
		}
		srcs = append(srcs, it)
	}
	return srcs, nil
}

func (s *Store) get(collection, location, id string, visible uint64) (Record, bool, error) {
	col, ok := s.cols[collection]
	if !ok {
		return Record{}, false, nil
	}
	key, err := makeKey(col, location, id)
	if err != nil {
		return Record{}, false, err
	}
	r, err := s.lookup(key, visible)
	if err != nil || r == nil || !r.live() {
		return Record{}, false, err
	}
	err = s.payload(r)
	return s.record(r), true, err
}

// Get returns the live record with this id at this location.
func (s *Store) Get(collection, location, id string) (Record, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.get(collection, location, id, s.visible)
}

// Seq is the seq of the last write readers can see.
func (s *Store) Seq() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.visible
}

// Scan calls visit with the live records at or below a zone, in key order,
// until visit returns false. after, when not nil, is the last record of the
// previous page: the scan starts behind it.
func (s *Store) Scan(collection, zone string, after *Record, visit func(Record) bool) error {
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
		lo = append(lo, 0) // the first key behind it
	}
	return s.scan(lo, hi, func(r *row) (bool, error) {
		err := s.payload(r)
		return err == nil && visit(s.record(r)), err
	})
}

// ScanWith is Scan that reads a payload only where load says so: a record
// visit gets without it has Payload nil. visit also gets the payload's length.
func (s *Store) ScanWith(collection, zone string, after *Record, load func(Record) bool, visit func(Record, int) bool) error {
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
	return s.scan(lo, hi, func(r *row) (bool, error) {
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

// Collections lists the collections that have held records, by name.
func (s *Store) Collections() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []string
	for _, name := range s.colNames {
		if !strings.HasPrefix(name, "\x00") {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

// scan visits the live rows of [lo, hi), without their payloads.
func (s *Store) scan(lo, hi []byte, visit func(*row) (bool, error)) error {
	srcs, err := s.sources(lo)
	if err != nil {
		return err
	}
	return eachKey(srcs, func(real, _ []*row) (bool, error) {
		switch {
		case len(real) == 0 || !real[0].live() && bytes.Compare(real[0].key, hi) < 0:
			return true, nil
		case bytes.Compare(real[0].key, hi) >= 0:
			return false, nil
		}
		return visit(real[0])
	})
}

// span is what the rows of a key range add up to, and the key heads of its
// first and last row.
type span struct {
	sum         sums
	first, last []byte
}

func (a *span) ends(first, last []byte) {
	if a.first == nil || bytes.Compare(first, a.first) < 0 {
		a.first = first
	}
	if a.last == nil || bytes.Compare(last, a.last) > 0 {
		a.last = last
	}
}

// spans adds up the neighbouring key ranges [bounds[i], bounds[i+1]). Each
// memtable adds its rows of each range, each segment whole pages from its
// index and the rows of the pages a bound falls in.
func (s *Store) spans(bounds [][]byte) ([]span, error) {
	out := make([]span, len(bounds)-1)
	lo, hi := bounds[0], bounds[len(bounds)-1]
	for _, l := range []*skiplist{s.mem, s.imm} {
		if l == nil {
			continue
		}
		i := 0
		for n := l.seek(lo, nil); n != nil && bytes.Compare(n.r.key, hi) < 0; n = n.next[0] {
			r := n.r.at(s.visible)
			if r == nil {
				continue
			}
			for bytes.Compare(r.key, bounds[i+1]) >= 0 {
				i++
			}
			out[i].sum.addRow(r)
			out[i].ends(r.key[:headLen], r.key[:headLen])
			if r.old != nil {
				out[i].sum.addRow(r.old)
			}
		}
	}
	for _, g := range s.segs {
		from, err := g.seek(s.cache, lo)
		if err != nil {
			return nil, err
		}
		end, err := g.seek(s.cache, hi)
		if err != nil {
			return nil, err
		}
		for i := 0; i < len(out) && from != end; i++ {
			to := end
			if i < len(out)-1 {
				if to, err = g.seek(s.cache, bounds[i+1]); err != nil {
					return nil, err
				}
			}
			if from == to {
				continue
			}
			if err := g.sumRange(s.cache, from, to, &out[i].sum); err != nil {
				return nil, err
			}
			first, last, err := g.ends(s.cache, from, to)
			if err != nil {
				return nil, err
			}
			out[i].ends(first, last)
			from = to
		}
	}
	return out, nil
}

// Sum is the count and the additive sums of the records of a zone. Only is
// the one location that holds all of them, or "" when they are at several:
// the key rule of a /sets read (query.md).
type Sum struct {
	Count   int64
	Weight  float64
	Metrics []float64
	Only    string
}

// Children returns what a /sets read of a zone needs: [0] is the records
// placed exactly at the zone, [1+c] everything below its child c.
func (s *Store) Children(collection, zone string) (out [65]Sum, err error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	col, ok := s.cols[collection]
	lo, hi, err := zoneRange(col, zone)
	if err != nil || !ok {
		return out, err
	}
	depth := int(lo[headLen-1])
	if depth >= locLen*8/6 {
		return out, fmt.Errorf("zonelog: zone %q has no children", zone)
	}
	// Bounds: the zone itself, its 64 children at depth+1, the zone's end.
	bounds := make([][]byte, 66)
	bounds[0], bounds[65] = lo, hi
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
	spans, err := s.spans(bounds)
	for i, a := range spans {
		if err != nil || a.sum.at(1) == 0 {
			continue
		}
		metrics := make([]float64, max(a.sum.cols()-3, 0))
		for c := range metrics {
			metrics[c] = a.sum.at(3 + c)
		}
		out[i] = Sum{Count: int64(math.Round(a.sum.at(1))), Weight: a.sum.at(2), Metrics: metrics}
		out[i].Only, err = s.only(a, bounds[i], bounds[i+1])
	}
	return out, err
}

// only names the location of a range whose live records all sit at one
// location, or "". When the first and last row of the range are at one
// location, that is it. When they are not and every row is a live record,
// there are several. Otherwise the range holds tombstones or replaced
// versions, and the records at the location of the first live record must
// count as many as the whole range.
func (s *Store) only(a span, lo, hi []byte) (string, error) {
	head := a.first
	if !bytes.Equal(a.first, a.last) {
		if a.sum.at(0) == a.sum.at(1) {
			return "", nil
		}
		head = nil
		err := s.scan(lo, hi, func(r *row) (bool, error) {
			if r.flags&flagUncounted != 0 {
				return true, nil
			}
			head = r.key[:headLen]
			return false, nil
		})
		if err != nil || head == nil {
			return "", err
		}
		end := bytes.Clone(head)
		end[headLen-1]++ // the same location one level deeper: behind every id
		at, err := s.spans([][]byte{head, end})
		if err != nil || at[0].sum.at(1) != a.sum.at(1) {
			return "", err
		}
	}
	return locString(head[2:2+locLen], int(head[headLen-1])), nil
}

// Seal is the digest of the live records of a zone at a seq. Two stores that
// hold the same records of the zone have the same digest.
type Seal struct {
	Seq     uint64
	Digest  [32]byte
	Records int64
	Bytes   int64
}

// Seal reads the zone once. Collection number and seq are not hashed: they
// are local to a store.
func (s *Store) Seal(collection, zone string) (Seal, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	seal := Seal{Seq: s.visible}
	col, ok := s.cols[collection]
	lo, hi, err := zoneRange(col, zone)
	if err != nil || !ok {
		return seal, err
	}
	h := sha256.New()
	err = s.scan(lo, hi, func(r *row) (bool, error) {
		if err := s.payload(r); err != nil {
			return false, err
		}
		value := appendValue(binary.LittleEndian.AppendUint64(nil, r.req), r)
		h.Write(binary.LittleEndian.AppendUint32(nil, uint32(len(r.key)+len(value))))
		h.Write(r.key[2:])
		h.Write(value)
		seal.Records, seal.Bytes = seal.Records+1, seal.Bytes+int64(len(r.key)-2+len(value))
		return true, nil
	})
	h.Sum(seal.Digest[:0])
	return seal, err
}

// Mirror applies a tail to a staged copy and records under the control name
// how far the copy has come, in the same frame. A tail that does not start
// where the last one ended is refused: nothing is skipped, nothing is
// applied twice.
func (s *Store) Mirror(name string, tail Tail) error {
	progress := Mutation{Record: Record{Collection: Control, ID: name, Payload: []byte(strconv.FormatUint(tail.Through, 10))}}
	_, err := s.Apply(append(tail.Mutations[:len(tail.Mutations):len(tail.Mutations)], progress), func(get Getter) error {
		r, ok, err := get(Control, "", name)
		if at, _ := strconv.ParseUint(string(r.Payload), 10, 64); err == nil && (!ok || at != tail.After) {
			err = fmt.Errorf("%w: copy is at %d, tail starts at %d", ErrSequence, at, tail.After)
		}
		return err
	})
	return err
}

// Ingest installs the records of a zone from a staged store as one new
// segment. The staged store is where a receiver keeps a zone it does not
// hold yet, out of every read; the manifest rename that names the segment is
// the cut. The zone must hold no live record here.
func (s *Store) Ingest(from *Store, collection, zone string) error {
	// Tombstones of the zone must be in segments, below the new one.
	if err := s.Flush(); err != nil {
		return err
	}
	s.mu.Lock()
	col, err := s.collection(collection)
	if err == nil {
		var lo, hi []byte
		if lo, hi, err = zoneRange(col, zone); err == nil {
			err = s.scan(lo, hi, func(*row) (bool, error) { return false, fmt.Errorf("zonelog: ingest over live records") })
		}
	}
	if err != nil {
		s.mu.Unlock()
		return err
	}
	// The rows take one seq of this store, logged as a frame of its own.
	s.seq++
	seq, id := s.seq, s.nextFile
	s.nextFile++
	s.pending = appendFrame(s.pending, seq, 1, nil)
	s.mu.Unlock()

	w, err := newSegWriter(s.fs, id, 0)
	if err != nil {
		return err
	}
	from.mu.RLock()
	fromCol := from.cols[collection]
	flo, fhi, _ := zoneRange(fromCol, zone)
	err = from.scan(flo, fhi, func(r *row) (bool, error) {
		if err := from.payload(r); err != nil {
			return false, err
		}
		local := &row{key: bytes.Clone(r.key), flags: r.flags, seq: seq, req: r.req, weight: r.weight, metrics: r.metrics, payload: r.payload}
		binary.BigEndian.PutUint16(local.key, col)
		return true, w.add(local)
	})
	from.mu.RUnlock()
	if err == nil {
		err = w.finish(!s.opt.NoSync)
	} else {
		w.abort()
	}
	if err == nil {
		err = s.sync(seq)
	}
	if err != nil {
		return err
	}
	g, err := openSegment(s.fs, id)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.segs = append(s.segs, g)
	if err = s.writeManifest(); err == nil {
		err = s.dropPayloadFiles()
	}
	return err
}

// Drop deletes up to limit records at or below a zone and reports how many:
// 0 when the zone is empty. It is how a donor collects a zone it has
// transferred, in bounded steps that a restart can resume.
func (s *Store) Drop(collection, zone string, limit int) (int, error) {
	var batch []Mutation
	s.mu.RLock()
	col, ok := s.cols[collection]
	lo, hi, err := zoneRange(col, zone)
	if err == nil && ok {
		err = s.scan(lo, hi, func(r *row) (bool, error) {
			gone := s.record(r)
			batch = append(batch, Mutation{Record: Record{Collection: collection, Location: gone.Location, ID: gone.ID, Deleted: true}})
			return len(batch) < limit, nil
		})
	}
	s.mu.RUnlock()
	if err != nil || len(batch) == 0 {
		return 0, err
	}
	_, err = s.Apply(batch, nil)
	return len(batch), err
}
