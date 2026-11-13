package zonelog

import (
	"encoding/binary"
	"hash/fnv"
	"math"
)

// Record is one user record. Weight 0 is read as 1: a plain record counts
// once, a pre-aggregated one carries its weight (IXR1).
type Record struct {
	Collection string
	Location   string
	ID         string
	Weight     float64
	Metrics    []float64
	Payload    []byte
	Deleted    bool
	Seq        uint64 // set by the store
}

const (
	flagDeleted = 1 << iota
	flagPayload
	// A retraction row cancels the sums of an older version of its key that
	// lives in an older segment. Its weight and metrics are stored negated.
	flagRetract
)

// row is a record in the store's own shape. Memtable rows carry their
// payload; rows read from a segment carry where it is.
type row struct {
	key     []byte
	flags   byte
	seq     uint64
	weight  float64
	metrics []float64
	payload []byte
	old     *row // memtable only: the retraction of the version on disk

	src  *segment
	voff uint64
	vlen uint32
}

func (r *row) live() bool { return r.flags&(flagDeleted|flagRetract) == 0 }

// retraction is the row that subtracts r from every sum.
func (r *row) retraction(seq uint64) *row {
	out := &row{key: r.key, flags: flagRetract | r.flags&flagDeleted, seq: seq, weight: -r.weight}
	out.metrics = make([]float64, len(r.metrics))
	for i, v := range r.metrics {
		out.metrics[i] = -v
	}
	return out
}

// sums is [count, weight, metrics...]. Every row adds to it, so the sum of a
// key range is the sum of its rows in every segment and in the memtable,
// with no lookup of which version wins.
type sums []float64

func (s *sums) grow(n int) {
	for len(*s) < n {
		*s = append(*s, 0)
	}
}

func (s *sums) addRow(r *row) {
	s.grow(2 + len(r.metrics))
	(*s)[0] += float64(countOf(r.flags))
	(*s)[1] += r.weight
	for i, v := range r.metrics {
		(*s)[2+i] += v
	}
}

func (s *sums) add(o sums) {
	s.grow(len(o))
	for i, v := range o {
		(*s)[i] += v
	}
}

func countOf(flags byte) int {
	switch flags & (flagDeleted | flagRetract) {
	case 0:
		return 1
	case flagRetract:
		return -1
	}
	return 0
}

// appendValue writes the IXR1 value: version, flags, metric count, 0,
// payload length, weight, metrics, payload.
func appendValue(b []byte, r *row) []byte {
	b = append(b, 1, r.flags, byte(len(r.metrics)), 0)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(r.payload)))
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(r.weight))
	for _, v := range r.metrics {
		b = binary.LittleEndian.AppendUint64(b, math.Float64bits(v))
	}
	return append(b, r.payload...)
}

// readValue is the inverse of appendValue; it returns the bytes it used, or
// 0 when b is short or not version 1.
func readValue(b []byte, r *row) int {
	if len(b) < 16 || b[0] != 1 {
		return 0
	}
	m, p := int(b[2]), int(binary.LittleEndian.Uint32(b[4:]))
	if len(b) < 16+8*m+p {
		return 0
	}
	r.flags = b[1]
	r.weight = math.Float64frombits(binary.LittleEndian.Uint64(b[8:]))
	r.metrics = make([]float64, m)
	for i := range m {
		r.metrics[i] = math.Float64frombits(binary.LittleEndian.Uint64(b[16+8*i:]))
	}
	if p > 0 {
		r.payload = append([]byte(nil), b[16+8*m:16+8*m+p]...)
	}
	return 16 + 8*m + p
}

func hash64(parts ...[]byte) uint64 {
	h := fnv.New64a()
	for _, p := range parts {
		h.Write(p)
	}
	return h.Sum64()
}

func (s *Store) record(r *row) Record {
	out := Record{
		Collection: s.colNames[binary.BigEndian.Uint16(r.key)],
		Location:   locString(r.key[2:2+locLen], int(r.key[headLen-1])),
		ID:         string(r.key[headLen:]),
		Weight:     r.weight,
		Metrics:    r.metrics,
		Payload:    r.payload,
		Deleted:    r.flags&flagDeleted != 0,
		Seq:        r.seq,
	}
	return out
}
