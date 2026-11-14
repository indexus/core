package zonelog

import (
	"bufio"
	"bytes"
	"container/list"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"hash/crc32"
	"maps"
	"math"
	"math/bits"
	"slices"
	"sort"
	"sync"
)

// A segment NNN.seg is immutable: pages of rows laid out as columns, then
// the page index, a Bloom filter of the keys, the payload files it points
// into, and a footer. Payloads are in payload files NNN.val, written with
// the segment of the same number. A merge copies small payloads into its own
// payload file and keeps pointing at the large ones, so those are written
// once.
//
//	page    u16 rows n | u8 metric columns m | u8 1 when rows have payloads | u32 id bytes | 8 × 0
//	        [n][15]u8 key heads | [n]u8 flags | [n]u8 metric count | [n]u16 id end
//	        [n]u64 seq | [n]u64 request | [n]f64 weight
//	        with payloads: [n]u32 payload file | [n]u64 offset | [n]u32 bytes
//	        [m][n]f64 metrics | id bytes | u32 CRC
//	tail    u32 pages | per page: u32 n, first key | u32 n, last key |
//	        u64 offset | u32 bytes | u32 n, [n]f64 sums
//	        u32 n, filter | u32 files | per file: u64 file, u64 bytes |
//	        u64 rows | u64 highest seq (all little endian)
//	footer  u64 tail offset | u32 CRC of the tail | "ZLS3"
//
// A segment written before (footer "ZLS2") has its tail in gob: Open
// rewrites that tail once (upgradeSegment).
const (
	pageRows   = 256
	superPages = 64
	pageHeader = 16
	footerLen  = 16
	bloomBits  = 10
	bloomK     = 6
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type pageRef struct {
	First, Last []byte
	Off         uint64
	Size        uint32
	Sum         sums
}

// segTail is what a segment keeps in memory once open.
type segTail struct {
	Index  []pageRef
	Bloom  []byte           // filter of the keys
	Files  map[uint64]int64 // payload bytes this segment points at, by file
	Rows   uint64
	MaxSeq uint64
}

type segment struct {
	segTail
	id    uint64
	f     File
	super []sums // sums of each run of superPages pages
	bytes int64
}

func segName(id uint64) string { return fmt.Sprintf("%08d.seg", id) }
func valName(id uint64) string { return fmt.Sprintf("%08d.val", id) }

type page struct {
	raw                                       []byte
	n, m                                      int
	flags, nmet, idEnd, seq, req, weight, val int
	met, ids                                  int
}

// layout places the columns of a page of n rows and m metric columns.
func layout(n, m int, payloads bool) *page {
	p := &page{n: n, m: m, flags: pageHeader + n*headLen}
	p.nmet, p.idEnd, p.seq, p.req = p.flags+n, p.flags+2*n, p.flags+4*n, p.flags+12*n
	p.weight, p.val = p.flags+20*n, p.flags+28*n
	p.met = p.val
	if payloads {
		p.met += 16 * n
	}
	p.ids = p.met + 8*n*m
	return p
}

func parsePage(raw []byte) (*page, error) {
	if len(raw) < pageHeader+4 || crc32.Checksum(raw[:len(raw)-4], crcTable) != binary.LittleEndian.Uint32(raw[len(raw)-4:]) {
		return nil, fmt.Errorf("zonelog: damaged page")
	}
	p := layout(int(binary.LittleEndian.Uint16(raw)), int(raw[2]), raw[3] == 1)
	p.raw = raw
	return p, nil
}

func (p *page) f64(at int) float64 {
	return math.Float64frombits(binary.LittleEndian.Uint64(p.raw[at:]))
}

func (p *page) head(i int) []byte { return p.raw[pageHeader+i*headLen : pageHeader+(i+1)*headLen] }

func (p *page) id(i int) []byte {
	start := 0
	if i > 0 {
		start = int(binary.LittleEndian.Uint16(p.raw[p.idEnd+2*i-2:]))
	}
	return p.raw[p.ids+start : p.ids+int(binary.LittleEndian.Uint16(p.raw[p.idEnd+2*i:]))]
}

// search returns the first row whose key is not below key.
func (p *page) search(key []byte) int {
	return sort.Search(p.n, func(i int) bool {
		c := bytes.Compare(p.head(i), key[:headLen])
		if c == 0 {
			c = bytes.Compare(p.id(i), key[headLen:])
		}
		return c >= 0
	})
}

// sum adds rows [i, j) to out, column by column.
func (p *page) sum(i, j int, out *sums) {
	out.grow(3 + p.m)
	s := *out
	for r := i; r < j; r++ {
		rows, count := countOf(p.raw[p.flags+r])
		s.put(0, rows)
		s.put(1, count)
		s.put(2, p.f64(p.weight+8*r))
	}
	for c := range p.m {
		col := p.met + 8*p.n*c
		for r := i; r < j; r++ {
			s.put(3+c, p.f64(col+8*r))
		}
	}
}

// row copies row i out of the page, without its payload.
func (p *page) row(i int) *row {
	r := &row{key: append(append(make([]byte, 0, headLen+16), p.head(i)...), p.id(i)...), flags: p.raw[p.flags+i]}
	r.seq = binary.LittleEndian.Uint64(p.raw[p.seq+8*i:])
	r.req = binary.LittleEndian.Uint64(p.raw[p.req+8*i:])
	r.weight = p.f64(p.weight + 8*i)
	r.metrics = make([]float64, p.raw[p.nmet+i])
	for c := range r.metrics {
		r.metrics[c] = p.f64(p.met + 8*(p.n*c+i))
	}
	if p.met != p.val {
		r.val = uint64(binary.LittleEndian.Uint32(p.raw[p.val+4*i:]))
		r.voff = binary.LittleEndian.Uint64(p.raw[p.val+4*p.n+8*i:])
		r.vlen = binary.LittleEndian.Uint32(p.raw[p.val+12*p.n+4*i:])
	}
	return r
}

// cache keeps parsed pages up to a byte budget, least recently used out first.
type cache struct {
	mu    sync.Mutex
	limit int
	used  int
	byKey map[[2]uint64]*list.Element
	order *list.List
}

type cached struct {
	key  [2]uint64
	v    any
	size int
}

func newCache(limit int) *cache {
	return &cache{limit: limit, byKey: map[[2]uint64]*list.Element{}, order: list.New()}
}

func (g *segment) readPage(i int) (*page, error) {
	raw := make([]byte, g.Index[i].Size)
	if _, err := g.f.ReadAt(raw, int64(g.Index[i].Off)); err != nil {
		return nil, err
	}
	return parsePage(raw)
}

func (c *cache) page(g *segment, i int) (*page, error) {
	p, err := c.get([2]uint64{g.id, uint64(i)}, func() (any, int, error) {
		p, err := g.readPage(i)
		if err != nil {
			return nil, 0, err
		}
		return p, len(p.raw), nil
	})
	if err != nil {
		return nil, err
	}
	return p.(*page), nil
}

// get returns what is cached under key, or loads it and keeps it: a page,
// or a payload frame.
func (c *cache) get(key [2]uint64, load func() (any, int, error)) (any, error) {
	c.mu.Lock()
	if e := c.byKey[key]; e != nil {
		c.order.MoveToFront(e)
		c.mu.Unlock()
		return e.Value.(*cached).v, nil
	}
	c.mu.Unlock()
	v, size, err := load()
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byKey[key] == nil {
		c.byKey[key] = c.order.PushFront(&cached{key, v, size})
		c.used += size
	}
	for c.used > c.limit && c.order.Len() > 1 {
		last := c.order.Remove(c.order.Back()).(*cached)
		delete(c.byKey, last.key)
		c.used -= last.size
	}
	return v, nil
}

// pos is a row of a segment: page and row in the page.
type pos struct{ page, row int }

// seek returns the first row whose key is not below key.
func (g *segment) seek(c *cache, key []byte) (pos, error) {
	i := sort.Search(len(g.Index), func(i int) bool { return bytes.Compare(g.Index[i].First, key) > 0 }) - 1
	if i < 0 {
		return pos{}, nil
	}
	if bytes.Compare(key, g.Index[i].Last) > 0 {
		return pos{i + 1, 0}, nil // between two pages: no page to read
	}
	p, err := c.page(g, i)
	if err != nil {
		return pos{}, err
	}
	return pos{i, p.search(key)}, nil
}

// sumRange adds the rows [a, b) to out: runs of superPages whole pages from
// their sums, other whole pages from the index, the two partial pages from
// their columns. The cost does not grow with the size of the range.
func (g *segment) sumRange(c *cache, a, b pos, out *sums) error {
	for a != b {
		last := a.page == b.page
		if a.row == 0 && a.page%superPages == 0 && a.page+superPages <= b.page {
			out.add(g.super[a.page/superPages])
			a.page += superPages
			continue
		}
		if a.row == 0 && !last {
			out.add(g.Index[a.page].Sum)
		} else {
			p, err := c.page(g, a.page)
			if err != nil {
				return err
			}
			end := p.n
			if last {
				end = b.row
			}
			p.sum(a.row, end, out)
		}
		if last {
			break
		}
		a = pos{a.page + 1, 0}
	}
	return nil
}

// ends returns the key heads of the first and the last row of [a, b), which
// is not empty.
func (g *segment) ends(c *cache, a, b pos) (first, last []byte, err error) {
	first, last = g.Index[a.page].First[:headLen], nil
	if a.row > 0 {
		p, err := c.page(g, a.page)
		if err != nil {
			return nil, nil, err
		}
		first = p.head(a.row)
	}
	if b.row == 0 {
		return first, g.Index[b.page-1].Last[:headLen], nil
	}
	p, err := c.page(g, b.page)
	if err != nil {
		return nil, nil, err
	}
	return first, p.head(b.row - 1), nil
}

func bloomSet(bits []byte, h uint64, set bool) bool {
	n, step := uint64(len(bits))*8, h>>32|1
	for range bloomK {
		at := h % n
		if set {
			bits[at/8] |= 1 << (at % 8)
		} else if bits[at/8]&(1<<(at%8)) == 0 {
			return false
		}
		h += step
	}
	return true
}

// get returns the stored row of key, or nil.
func (g *segment) get(c *cache, key []byte) (*row, error) {
	if !bloomSet(g.Bloom, hash64(key), false) {
		return nil, nil
	}
	at, err := g.seek(c, key)
	if err != nil || at.page == len(g.Index) {
		return nil, err
	}
	p, err := c.page(g, at.page)
	if err != nil {
		return nil, err
	}
	if r := p.row(at.row); bytes.Equal(r.key, key) {
		return r, nil
	}
	return nil, nil
}

// segIter walks a segment from a position. Without a cache it reads each
// page itself: that is a merge, which must not push hot pages out.
type segIter struct {
	g   *segment
	c   *cache
	at  pos
	p   *page
	cur *row
}

func (g *segment) from(c *cache, at pos) (*segIter, error) {
	it := &segIter{g: g, c: c, at: at}
	return it, it.load()
}

func (it *segIter) row() *row { return it.cur }

func (it *segIter) load() (err error) {
	it.cur = nil
	if it.p != nil && it.at.row >= it.p.n {
		it.at, it.p = pos{it.at.page + 1, 0}, nil
	}
	if it.at.page >= len(it.g.Index) {
		return nil
	}
	if it.p == nil {
		if it.c == nil {
			it.p, err = it.g.readPage(it.at.page)
		} else {
			it.p, err = it.c.page(it.g, it.at.page)
		}
		if err != nil {
			return err
		}
	}
	it.cur = it.p.row(it.at.row)
	return nil
}

func (it *segIter) next() error {
	it.at.row++
	return it.load()
}

func openSegment(fs FS, id uint64) (*segment, error) {
	g := &segment{id: id}
	var err error
	if g.f, err = fs.Open(segName(id)); err != nil {
		return nil, err
	}
	if g.bytes, err = g.f.Size(); err != nil {
		return nil, err
	}
	_, tail, magic, err := readTail(g.f, g.bytes)
	if err == nil && magic != "ZLS3" {
		err = fmt.Errorf("format %q", magic)
	}
	if err == nil {
		g.segTail, err = decodeTail(tail)
	}
	if err != nil {
		g.f.Close()
		return nil, fmt.Errorf("zonelog: segment %d: %v", id, err)
	}
	for i, ref := range g.Index {
		if i%superPages == 0 {
			g.super = append(g.super, nil)
		}
		g.super[len(g.super)-1].add(ref.Sum)
	}
	return g, nil
}

// memory is what the segment keeps in RAM: its index and its filter.
func (g *segment) memory() (n int) {
	for _, ref := range g.Index {
		n += len(ref.First) + len(ref.Last) + 8*len(ref.Sum) + 112
	}
	return n + len(g.Bloom)
}

// segWriter builds a segment from rows given in key order. A row that
// carries its payload gets it written to the segment's own payload file; a
// row that only points at a payload keeps pointing.
type segWriter struct {
	segTail
	fs        FS
	id        uint64
	f, v      File
	bw        *bufio.Writer
	vw        *valWriter
	off, voff uint64
	rows      []*row
	shared    int // shallowest boundary inside the current page
	held      int // payload bytes waiting in rows
}

func newSegWriter(fs FS, id, expectRows uint64) (*segWriter, error) {
	w := &segWriter{fs: fs, id: id, shared: locLen * 8}
	w.Bloom, w.Files = make([]byte, expectRows*bloomBits/8+8), map[uint64]int64{}
	var err error
	if w.f, err = fs.Create(segName(id)); err != nil {
		return nil, err
	}
	w.bw = bufio.NewWriterSize(w.f, 1<<20)
	return w, nil
}

// add appends a row. Rows of one key (a record and its retraction) stay in
// one page, so a seek never lands between them. A page ends at pageRows
// rows or 1 MB of payloads to copy, or earlier, from a quarter full, where the keys cross a zone
// boundary shallower than any inside the page: the children of a large zone
// then start on page boundaries, and their sums need no page at all.
func (w *segWriter) add(r *row) error {
	if n := len(w.rows); n > 0 && !bytes.Equal(w.rows[n-1].key, r.key) {
		shared := sharedDepth(w.rows[n-1].key, r.key)
		if n >= pageRows || w.held >= 1<<20 || n >= pageRows/4 && shared < w.shared {
			if err := w.flushPage(); err != nil {
				return err
			}
			w.shared, shared = locLen*8, locLen*8
		}
		w.shared = min(w.shared, shared)
	}
	w.rows, w.held = append(w.rows, r), w.held+len(r.payload)
	return nil
}

// sharedDepth is how many location characters two keys have in common; below
// zero when they are in different collections.
func sharedDepth(a, b []byte) int {
	for i := range headLen - 1 {
		if x := a[i] ^ b[i]; x != 0 {
			return (8*i+bits.LeadingZeros8(x)-16+6)/6 - 1
		}
	}
	return locLen * 8
}

func (w *segWriter) flushPage() error {
	n, m, idBytes, payloads := len(w.rows), 0, 0, false
	var sum sums
	for _, r := range w.rows {
		m = max(m, len(r.metrics))
		idBytes += len(r.key) - headLen
		payloads = payloads || len(r.payload) > 0 || r.vlen > 0
		sum.addRow(r)
		bloomSet(w.Bloom, hash64(r.key), true)
		w.MaxSeq = max(w.MaxSeq, r.seq)
	}
	p := layout(n, m, payloads)
	raw := make([]byte, p.ids, p.ids+idBytes+4)
	binary.LittleEndian.PutUint16(raw, uint16(n))
	raw[2] = byte(m)
	if payloads {
		raw[3] = 1
	}
	binary.LittleEndian.PutUint32(raw[4:], uint32(idBytes))
	idEnd := 0
	for i, r := range w.rows {
		copy(raw[pageHeader+i*headLen:], r.key[:headLen])
		raw[p.flags+i], raw[p.nmet+i] = r.flags, byte(len(r.metrics))
		idEnd += len(r.key) - headLen
		binary.LittleEndian.PutUint16(raw[p.idEnd+2*i:], uint16(idEnd))
		binary.LittleEndian.PutUint64(raw[p.seq+8*i:], r.seq)
		binary.LittleEndian.PutUint64(raw[p.req+8*i:], r.req)
		binary.LittleEndian.PutUint64(raw[p.weight+8*i:], math.Float64bits(r.weight))
		for c, v := range r.metrics {
			binary.LittleEndian.PutUint64(raw[p.met+8*(n*c+i):], math.Float64bits(v))
		}
		val, voff, vlen := r.val, r.voff, r.vlen
		if len(r.payload) > 0 {
			if err := w.writePayload(r.payload); err != nil {
				return err
			}
			val, voff, vlen = w.id, w.voff, uint32(len(r.payload))
			w.voff += uint64(vlen)
		}
		if vlen > 0 {
			w.Files[val] += int64(vlen)
			binary.LittleEndian.PutUint32(raw[p.val+4*i:], uint32(val))
			binary.LittleEndian.PutUint64(raw[p.val+4*n+8*i:], voff)
			binary.LittleEndian.PutUint32(raw[p.val+12*n+4*i:], vlen)
		}
	}
	for _, r := range w.rows {
		raw = append(raw, r.key[headLen:]...)
	}
	raw = binary.LittleEndian.AppendUint32(raw, crc32.Checksum(raw, crcTable))
	w.Index = append(w.Index, pageRef{w.rows[0].key, w.rows[n-1].key, w.off, uint32(len(raw)), sum})
	w.off, w.Rows = w.off+uint64(len(raw)), w.Rows+uint64(n)
	w.rows, w.held = w.rows[:0], 0
	_, err := w.bw.Write(raw)
	return err
}

func (w *segWriter) writePayload(b []byte) (err error) {
	if w.v == nil {
		if w.v, err = w.fs.Create(valName(w.id)); err != nil {
			return err
		}
		w.vw = newValWriter(w.v)
	}
	_, err = w.vw.Write(b)
	return err
}

// finish writes the tail and the footer, and syncs.
func (w *segWriter) finish(sync bool) error {
	if len(w.rows) > 0 {
		if err := w.flushPage(); err != nil {
			return err
		}
	}
	w.bw.Write(tailAndFooter(w.segTail, w.off))
	for i, f := range []File{w.f, w.v} {
		if f == nil {
			continue
		}
		err := []interface{ Flush() error }{w.bw, w.vw}[i].Flush()
		if err == nil && sync {
			err = f.Sync()
		}
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// readTail reads a segment's footer and its tail, checked.
func readTail(f File, size int64) (at int64, tail []byte, magic string, err error) {
	foot := make([]byte, footerLen)
	if _, err = f.ReadAt(foot, max(size-footerLen, 0)); err != nil {
		return 0, nil, "", fmt.Errorf("bad footer: %v", err)
	}
	at, magic = int64(binary.LittleEndian.Uint64(foot)), string(foot[12:])
	if at < 0 || at > size-footerLen {
		return 0, nil, "", fmt.Errorf("bad footer")
	}
	tail = make([]byte, size-footerLen-at)
	if _, err = f.ReadAt(tail, at); err != nil || crc32.Checksum(tail, crcTable) != binary.LittleEndian.Uint32(foot[8:]) {
		return 0, nil, "", fmt.Errorf("damaged index")
	}
	return at, tail, magic, nil
}

// tailAndFooter encodes a tail that starts at offset at, and its footer.
func tailAndFooter(t segTail, at uint64) []byte {
	le := binary.LittleEndian
	bytes32 := func(b, v []byte) []byte { return append(le.AppendUint32(b, uint32(len(v))), v...) }
	b := le.AppendUint32(nil, uint32(len(t.Index)))
	for _, ref := range t.Index {
		b = bytes32(bytes32(b, ref.First), ref.Last)
		b = le.AppendUint32(le.AppendUint64(b, ref.Off), ref.Size)
		b = le.AppendUint32(b, uint32(len(ref.Sum)))
		for _, x := range ref.Sum {
			b = le.AppendUint64(b, math.Float64bits(x))
		}
	}
	b = le.AppendUint32(bytes32(b, t.Bloom), uint32(len(t.Files)))
	for _, file := range slices.Sorted(maps.Keys(t.Files)) {
		b = le.AppendUint64(le.AppendUint64(b, file), uint64(t.Files[file]))
	}
	b = le.AppendUint64(le.AppendUint64(b, t.Rows), t.MaxSeq)
	foot := le.AppendUint32(le.AppendUint64(nil, at), crc32.Checksum(b, crcTable))
	return append(append(b, foot...), "ZLS3"...)
}

func decodeTail(b []byte) (t segTail, err error) {
	le := binary.LittleEndian
	short := false
	take := func(n uint64) []byte {
		if short = short || n > uint64(len(b)); short {
			return nil
		}
		v := b[:n]
		b = b[n:]
		return v
	}
	u32 := func() uint64 {
		if v := take(4); v != nil {
			return uint64(le.Uint32(v))
		}
		return 0
	}
	u64 := func() uint64 {
		if v := take(8); v != nil {
			return le.Uint64(v)
		}
		return 0
	}
	clone := func(v []byte) []byte {
		if len(v) == 0 {
			return nil
		}
		return bytes.Clone(v)
	}
	for n := u32(); n > 0 && !short; n-- {
		var ref pageRef
		ref.First, ref.Last = clone(take(u32())), clone(take(u32()))
		ref.Off, ref.Size = u64(), uint32(u32())
		for k := u32(); k > 0 && !short; k-- {
			ref.Sum = append(ref.Sum, math.Float64frombits(u64()))
		}
		t.Index = append(t.Index, ref)
	}
	t.Bloom = clone(take(u32()))
	for n := u32(); n > 0 && !short; n-- {
		if t.Files == nil {
			t.Files = map[uint64]int64{}
		}
		file := u64()
		t.Files[file] = int64(u64())
	}
	t.Rows, t.MaxSeq = u64(), u64()
	if short || len(b) != 0 {
		return segTail{}, fmt.Errorf("damaged index")
	}
	return t, nil
}

// upgradeSegment rewrites, once, the gob tail of a segment written before
// "ZLS3": the pages are copied as they are, then the tail in its binary
// form. The rename is the cut; a crash before it leaves a .tmp that Open
// removes.
func upgradeSegment(fs FS, id uint64) error {
	f, err := fs.Open(segName(id))
	if err != nil {
		return err
	}
	defer f.Close()
	size, err := f.Size()
	if err != nil {
		return err
	}
	at, tail, magic, err := readTail(f, size)
	if err != nil || magic != "ZLS2" {
		return err // a damaged or current segment: openSegment says which
	}
	var t segTail
	if err := gob.NewDecoder(bytes.NewReader(tail)).Decode(&t); err != nil {
		return fmt.Errorf("zonelog: segment %d: %v", id, err)
	}
	pages := make([]byte, at)
	if _, err := f.ReadAt(pages, 0); err != nil {
		return err
	}
	out, err := fs.Create(segName(id) + ".tmp")
	if err != nil {
		return err
	}
	_, err = out.Write(append(pages, tailAndFooter(t, uint64(at))...))
	if err == nil {
		err = out.Sync()
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = fs.Rename(segName(id)+".tmp", segName(id))
	}
	if err == nil {
		err = fs.Sync()
	}
	return err
}
