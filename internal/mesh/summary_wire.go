package mesh

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/indexus/go-indexus-core/internal/causal"
)

// SummaryWire is the media type of a summary-get answer in IXS1 (SUM-WIRE-1),
// the binary form of its SummaryStatus, Contributions and SummaryMore. A
// poll page holds up to 8192 contributions: in JSON, decoding them was the
// largest part of the CPU of a boundary poll (profiles of 2026-12-02).
//
// Layout, integers as unsigned varints unless said:
//
//	"IXS1", flags byte (1 more, 2 status, 4 delta)
//	strings: n, then n times length and bytes
//	endpoints: n, then n times vnode, storage and host string indexes, epoch
//	status, if flagged: endpoint index, epoch, revision, unavailable byte
//	contributions: n, then each:
//	  flags byte (1 incomplete, 2 exact is the location, 4 other exact,
//	              8 digest)
//	  holder endpoint index, collection string index
//	  location: bytes shared with the previous one, length and bytes of the rest
//	  exact string index if flag 4, digest string index if flag 8
//	  epoch, revision, generation, count (zigzag)
//	  metrics: n, then n float64, little endian
//
// Collections, digests, exacts and endpoints repeat across a page: they are
// written once in the tables. Locations come sorted, so each shares most of
// the previous one.
const SummaryWire = "application/x-indexus-summary-ixs1"

const (
	ixs1More   = 1
	ixs1Status = 2
	ixs1Delta  = 4

	ixs1Incomplete = 1
	ixs1ExactHere  = 2
	ixs1Exact      = 4
	ixs1Digest     = 8
)

// AppendSummary appends r's summary fields in IXS1.
func AppendSummary(dst []byte, r Response) []byte {
	var strs []string
	index := map[string]uint64{}
	str := func(s string) uint64 {
		i, ok := index[s]
		if !ok {
			i = uint64(len(strs))
			index[s] = i
			strs = append(strs, s)
		}
		return i
	}
	var ends []causal.Endpoint
	endIndex := map[causal.Endpoint]uint64{}
	end := func(e causal.Endpoint) uint64 {
		i, ok := endIndex[e]
		if !ok {
			i = uint64(len(ends))
			endIndex[e] = i
			ends = append(ends, e)
			str(e.VNode)
			str(e.Storage)
			str(e.Host)
		}
		return i
	}
	// tables first, from every value the body names
	if r.SummaryStatus != nil {
		end(r.SummaryStatus.Holder)
	}
	for i := range r.Contributions {
		c := &r.Contributions[i]
		end(c.Holder)
		str(c.Collection)
		if c.Exact != "" && c.Exact != c.Location {
			str(c.Exact)
		}
		if c.Digest != "" {
			str(c.Digest)
		}
	}
	dst = append(dst, "IXS1"...)
	flags := byte(0)
	if r.SummaryMore {
		flags |= ixs1More
	}
	if r.SummaryStatus != nil {
		flags |= ixs1Status
	}
	if r.SummaryDelta {
		flags |= ixs1Delta
	}
	dst = append(dst, flags)
	dst = binary.AppendUvarint(dst, uint64(len(strs)))
	for _, s := range strs {
		dst = binary.AppendUvarint(dst, uint64(len(s)))
		dst = append(dst, s...)
	}
	dst = binary.AppendUvarint(dst, uint64(len(ends)))
	for _, e := range ends {
		dst = binary.AppendUvarint(dst, index[e.VNode])
		dst = binary.AppendUvarint(dst, index[e.Storage])
		dst = binary.AppendUvarint(dst, index[e.Host])
		dst = binary.AppendUvarint(dst, e.Epoch)
	}
	if s := r.SummaryStatus; s != nil {
		dst = binary.AppendUvarint(dst, endIndex[s.Holder])
		dst = binary.AppendUvarint(dst, s.Epoch)
		dst = binary.AppendUvarint(dst, s.Revision)
		dst = append(dst, boolByte(s.Unavailable))
	}
	dst = binary.AppendUvarint(dst, uint64(len(r.Contributions)))
	previous := ""
	for i := range r.Contributions {
		c := &r.Contributions[i]
		f := byte(0)
		if c.Incomplete {
			f |= ixs1Incomplete
		}
		switch {
		case c.Exact == "":
		case c.Exact == c.Location:
			f |= ixs1ExactHere
		default:
			f |= ixs1Exact
		}
		if c.Digest != "" {
			f |= ixs1Digest
		}
		dst = append(dst, f)
		dst = binary.AppendUvarint(dst, endIndex[c.Holder])
		dst = binary.AppendUvarint(dst, index[c.Collection])
		shared := sharedPrefix(previous, c.Location)
		dst = binary.AppendUvarint(dst, uint64(shared))
		dst = binary.AppendUvarint(dst, uint64(len(c.Location)-shared))
		dst = append(dst, c.Location[shared:]...)
		previous = c.Location
		if f&ixs1Exact != 0 {
			dst = binary.AppendUvarint(dst, index[c.Exact])
		}
		if f&ixs1Digest != 0 {
			dst = binary.AppendUvarint(dst, index[c.Digest])
		}
		dst = binary.AppendUvarint(dst, c.Epoch)
		dst = binary.AppendUvarint(dst, c.Revision)
		dst = binary.AppendUvarint(dst, c.Generation)
		dst = binary.AppendVarint(dst, int64(c.Count))
		dst = binary.AppendUvarint(dst, uint64(len(c.Metrics)))
		for _, m := range c.Metrics {
			dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(m))
		}
	}
	return dst
}

var errIXS1 = errors.New("mesh: malformed IXS1 summary")

// DecodeSummary reads an IXS1 body into the summary fields of a Response.
// Its locations share one string and its metrics one array.
func DecodeSummary(b []byte) (Response, error) {
	var r Response
	d := ixs1Reader{b: b}
	if len(b) < 5 || string(b[:4]) != "IXS1" {
		return r, errIXS1
	}
	flags := b[4]
	d.at = 5
	strs := make([]string, d.count(1))
	for i := range strs {
		strs[i] = string(d.bytes(d.uint()))
	}
	strAt := func(i uint64) string {
		if i >= uint64(len(strs)) {
			d.err = errIXS1
			return ""
		}
		return strs[i]
	}
	ends := make([]causal.Endpoint, d.count(4))
	for i := range ends {
		ends[i] = causal.Endpoint{Owner: causal.Owner{VNode: strAt(d.uint()), Storage: strAt(d.uint())}, Host: strAt(d.uint()), Epoch: d.uint()}
	}
	endAt := func(i uint64) causal.Endpoint {
		if i >= uint64(len(ends)) {
			d.err = errIXS1
			return causal.Endpoint{}
		}
		return ends[i]
	}
	r.SummaryMore = flags&ixs1More != 0
	r.SummaryDelta = flags&ixs1Delta != 0
	if flags&ixs1Status != 0 {
		r.SummaryStatus = &SummaryStatus{Holder: endAt(d.uint()), Epoch: d.uint(), Revision: d.uint(), Unavailable: d.byte() != 0}
	}
	n := d.count(8)
	if n > 0 {
		r.Contributions = make([]Contribution, n)
	}
	// Locations rebuilt into one builder, cut into strings once it is full:
	// one allocation for every location of the page.
	type cut struct{ from, to int }
	cuts := make([]cut, n)
	exactHere := make([]bool, n)
	var all strings.Builder
	var metrics []float64
	previous := cut{}
	for i := 0; i < n && d.err == nil; i++ {
		c := &r.Contributions[i]
		f := d.byte()
		c.Incomplete = f&ixs1Incomplete != 0
		c.Holder = endAt(d.uint())
		c.Collection = strAt(d.uint())
		shared, rest := d.uint(), d.uint()
		if shared > uint64(previous.to-previous.from) {
			return r, errIXS1
		}
		from := all.Len()
		prefix := all.String()[previous.from : previous.from+int(shared)]
		all.WriteString(prefix)
		all.Write(d.bytes(rest))
		cuts[i] = cut{from, all.Len()}
		previous = cuts[i]
		if f&ixs1Exact != 0 {
			c.Exact = strAt(d.uint())
		}
		if f&ixs1Digest != 0 {
			c.Digest = strAt(d.uint())
		}
		c.Epoch, c.Revision, c.Generation = d.uint(), d.uint(), d.uint()
		c.Count = int(d.int())
		m := d.count(8)
		if m > 0 {
			if cap(metrics)-len(metrics) < m {
				metrics = make([]float64, 0, max(m, (n-i)*m))
			}
			start := len(metrics)
			for range m {
				metrics = append(metrics, math.Float64frombits(d.uint64()))
			}
			c.Metrics = metrics[start:len(metrics):len(metrics)]
		}
		exactHere[i] = f&ixs1ExactHere != 0
	}
	if d.err == nil && d.at != len(b) {
		d.err = fmt.Errorf("%w: %d bytes left", errIXS1, len(b)-d.at)
	}
	if d.err != nil {
		return Response{}, d.err
	}
	locations := all.String()
	for i := range r.Contributions {
		c := &r.Contributions[i]
		c.Location = locations[cuts[i].from:cuts[i].to]
		if exactHere[i] {
			c.Exact = c.Location
		}
	}
	return r, nil
}

type ixs1Reader struct {
	b   []byte
	at  int
	err error
}

func (d *ixs1Reader) uint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b[d.at:])
	if n <= 0 {
		d.err = errIXS1
		return 0
	}
	d.at += n
	return v
}

func (d *ixs1Reader) int() int64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Varint(d.b[d.at:])
	if n <= 0 {
		d.err = errIXS1
		return 0
	}
	d.at += n
	return v
}

// count is a length whose items take at least size bytes each: one the
// rest of the body cannot hold is malformed, never an allocation.
func (d *ixs1Reader) count(size int) int {
	v := d.uint()
	if v > uint64(len(d.b)-d.at)/uint64(size) {
		d.err = errIXS1
		return 0
	}
	return int(v)
}

func (d *ixs1Reader) byte() byte {
	if d.err != nil || d.at >= len(d.b) {
		d.err = errIXS1
		return 0
	}
	d.at++
	return d.b[d.at-1]
}

func (d *ixs1Reader) bytes(n uint64) []byte {
	if d.err != nil || n > uint64(len(d.b)-d.at) {
		d.err = errIXS1
		return nil
	}
	d.at += int(n)
	return d.b[d.at-int(n) : d.at]
}

func (d *ixs1Reader) uint64() uint64 {
	if d.err != nil || len(d.b)-d.at < 8 {
		d.err = errIXS1
		return 0
	}
	d.at += 8
	return binary.LittleEndian.Uint64(d.b[d.at-8:])
}

func sharedPrefix(a, b string) int {
	n := min(len(a), len(b))
	for i := range n {
		if a[i] != b[i] {
			return i
		}
	}
	return n
}

func boolByte(b bool) byte {
	if b {
		return 1
	}
	return 0
}
