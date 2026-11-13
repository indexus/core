package zonelog

import (
	"bufio"
	"bytes"
	"container/list"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"math/bits"
	"os"
	"sort"
	"sync"
)

// A segment is two files. NNN.seg holds pages of up to pageRows rows laid out
// as columns, then the page index and a Bloom filter of the keys, then a
// footer. NNN.val holds the payloads in key order. Both are immutable.
//
//	page    u16 rows n | u8 metric columns m | u8 0 | u32 id bytes | u64 payload base
//	        [n][15]u8 key heads | [n]u8 flags | [n]u8 metric count | [n]u16 id end
//	        [n]u64 seq | [n]f64 weight | [n]u32 payload end | [m][n]f64 metrics
//	        id bytes | u32 CRC
//	index   per page: u16 key bytes | first key | u16 key bytes | last key
//	        u64 offset | u32 bytes | u8 k | [k]f64 sums
//	footer  u64 index offset | u64 index bytes | u64 bloom bytes | u64 rows
//	        u64 max seq | u32 CRC of index and bloom | "ZLS1"
const (
	pageRows   = 256
	groupRows  = 16
	superPages = 64
	pageHeader = 16
	footerLen  = 48
	bloomBits  = 10
	bloomK     = 6
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type pageRef struct {
	first []byte
	last  []byte
	off   uint64
	size  uint32
	sum   sums
}

type segment struct {
	id     uint64
	f, v   *os.File
	index  []pageRef
	super  []sums // sums of each run of superPages pages
	bloom  []byte
	rows   uint64
	maxSeq uint64
	bytes  int64
}

type page struct {
	raw                                               []byte
	n, m                                              int
	valBase                                           uint64
	flags, nmet, idEnd, seq, weight, valEnd, met, ids int
	groups                                            sums
}

func parsePage(raw []byte) (*page, error) {
	if len(raw) < pageHeader+4 || crc32.Checksum(raw[:len(raw)-4], crcTable) != binary.LittleEndian.Uint32(raw[len(raw)-4:]) {
		return nil, fmt.Errorf("zonelog: damaged page")
	}
	p := &page{raw: raw, n: int(binary.LittleEndian.Uint16(raw)), m: int(raw[2])}
	p.valBase = binary.LittleEndian.Uint64(raw[8:])
	p.flags = pageHeader + p.n*headLen
	p.nmet = p.flags + p.n
	p.idEnd = p.nmet + p.n
	p.seq = p.idEnd + 2*p.n
	p.weight = p.seq + 8*p.n
	p.valEnd = p.weight + 8*p.n
	p.met = p.valEnd + 4*p.n
	p.ids = p.met + 8*p.n*p.m
	return p, nil
}

func (p *page) f64(at int) float64 {
	return math.Float64frombits(binary.LittleEndian.Uint64(p.raw[at:]))
}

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
		c := bytes.Compare(p.raw[pageHeader+i*headLen:pageHeader+(i+1)*headLen], key[:headLen])
		if c == 0 {
			c = bytes.Compare(p.id(i), key[headLen:])
		}
		return c >= 0
	})
}

// sumRows adds rows [i, j) to out, column by column.
func (p *page) sumRows(i, j int, out sums) {
	for r := i; r < j; r++ {
		out[0] += float64(countOf(p.raw[p.flags+r]))
		out[1] += p.f64(p.weight + 8*r)
	}
	for c := range p.m {
		col, acc := p.met+8*p.n*c, 0.0
		for r := i; r < j; r++ {
			acc += p.f64(col + 8*r)
		}
		out[2+c] += acc
	}
}

// sum adds rows [i, j) to out. A cached page keeps the sums of every group
// of groupRows rows, so a partial page costs at most two groups of rows.
func (p *page) sum(i, j int, out *sums) {
	out.grow(2 + p.m)
	width := 2 + p.m
	for i < j {
		if g := i / groupRows; i%groupRows == 0 && i+groupRows <= j && p.groups != nil {
			out.add(p.groups[g*width : (g+1)*width])
			i += groupRows
			continue
		}
		end := min(j, (i/groupRows+1)*groupRows)
		p.sumRows(i, end, *out)
		i = end
	}
}

func (p *page) buildGroups() {
	width := 2 + p.m
	p.groups = make(sums, (p.n/groupRows)*width)
	for g := range p.n / groupRows {
		p.sumRows(g*groupRows, (g+1)*groupRows, p.groups[g*width:(g+1)*width])
	}
}

// row copies row i out of the page, without its payload.
func (p *page) row(i int, g *segment) *row {
	head := p.raw[pageHeader+i*headLen : pageHeader+(i+1)*headLen]
	r := &row{key: append(append(make([]byte, 0, headLen+maxID/8), head...), p.id(i)...), src: g}
	r.flags = p.raw[p.flags+i]
	r.seq = binary.LittleEndian.Uint64(p.raw[p.seq+8*i:])
	r.weight = p.f64(p.weight + 8*i)
	r.metrics = make([]float64, p.raw[p.nmet+i])
	for c := range r.metrics {
		r.metrics[c] = p.f64(p.met + 8*(p.n*c+i))
	}
	end := binary.LittleEndian.Uint32(p.raw[p.valEnd+4*i:])
	start := uint32(0)
	if i > 0 {
		start = binary.LittleEndian.Uint32(p.raw[p.valEnd+4*i-4:])
	}
	r.voff, r.vlen = p.valBase+uint64(start), end-start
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
	key [2]uint64
	p   *page
}

func newCache(limit int) *cache {
	return &cache{limit: limit, byKey: map[[2]uint64]*list.Element{}, order: list.New()}
}

func (g *segment) readPage(i int) (*page, error) {
	raw := make([]byte, g.index[i].size)
	if _, err := g.f.ReadAt(raw, int64(g.index[i].off)); err != nil {
		return nil, err
	}
	return parsePage(raw)
}

func (c *cache) page(g *segment, i int) (*page, error) {
	key := [2]uint64{g.id, uint64(i)}
	c.mu.Lock()
	if e := c.byKey[key]; e != nil {
		c.order.MoveToFront(e)
		c.mu.Unlock()
		return e.Value.(*cached).p, nil
	}
	c.mu.Unlock()
	p, err := g.readPage(i)
	if err != nil {
		return nil, err
	}
	p.buildGroups()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byKey[key] == nil {
		c.byKey[key] = c.order.PushFront(&cached{key, p})
		c.used += len(p.raw) + 8*len(p.groups)
	}
	for c.used > c.limit && c.order.Len() > 1 {
		last := c.order.Remove(c.order.Back()).(*cached)
		delete(c.byKey, last.key)
		c.used -= len(last.p.raw) + 8*len(last.p.groups)
	}
	return p, nil
}

// pos is a row of a segment: page and row in the page.
type pos struct{ page, row int }

// seek returns the first row whose key is not below key.
func (g *segment) seek(c *cache, key []byte) (pos, error) {
	i := sort.Search(len(g.index), func(i int) bool { return bytes.Compare(g.index[i].first, key) > 0 }) - 1
	if i < 0 {
		return pos{}, nil
	}
	if bytes.Compare(key, g.index[i].last) > 0 {
		return pos{i + 1, 0}, nil // between two pages: no page to read
	}
	p, err := c.page(g, i)
	if err != nil {
		return pos{}, err
	}
	if r := p.search(key); r < p.n {
		return pos{i, r}, nil
	}
	return pos{i + 1, 0}, nil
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
			out.add(g.index[a.page].sum)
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
	if !bloomSet(g.bloom, hash64(key), false) {
		return nil, nil
	}
	at, err := g.seek(c, key)
	if err != nil || at.page == len(g.index) {
		return nil, err
	}
	p, err := c.page(g, at.page)
	if err != nil {
		return nil, err
	}
	if r := p.row(at.row, g); bytes.Equal(r.key, key) {
		return r, nil
	}
	return nil, nil
}

func (g *segment) payload(r *row) error {
	if r.vlen == 0 || r.payload != nil {
		return nil
	}
	r.payload = make([]byte, r.vlen)
	_, err := g.v.ReadAt(r.payload, int64(r.voff))
	return err
}

// segIter walks a segment from a position. With stream set it reads pages
// and payloads front to back without the cache: that is a merge.
type segIter struct {
	g      *segment
	c      *cache
	at     pos
	p      *page
	cur    *row
	stream *bufio.Reader
}

func (g *segment) from(c *cache, at pos, stream bool) (*segIter, error) {
	it := &segIter{g: g, c: c, at: at}
	if stream {
		it.stream = bufio.NewReaderSize(io.NewSectionReader(g.v, 0, 1<<62), 1<<20)
	}
	return it, it.load()
}

func (it *segIter) row() *row { return it.cur }

func (it *segIter) load() (err error) {
	it.cur = nil
	if it.p != nil && it.at.row >= it.p.n {
		it.at, it.p = pos{it.at.page + 1, 0}, nil
	}
	if it.at.page >= len(it.g.index) {
		return nil
	}
	if it.p == nil {
		if it.stream != nil {
			it.p, err = it.g.readPage(it.at.page)
		} else {
			it.p, err = it.c.page(it.g, it.at.page)
		}
		if err != nil {
			return err
		}
	}
	it.cur = it.p.row(it.at.row, it.g)
	if it.stream != nil && it.cur.vlen > 0 {
		it.cur.payload = make([]byte, it.cur.vlen)
		_, err = io.ReadFull(it.stream, it.cur.payload)
	}
	return err
}

func (it *segIter) next() error {
	it.at.row++
	return it.load()
}

func openSegment(dir string, id uint64) (*segment, error) {
	g := &segment{id: id}
	var err error
	if g.f, err = os.Open(segPath(dir, id, "seg")); err != nil {
		return nil, err
	}
	if g.v, err = os.Open(segPath(dir, id, "val")); err != nil {
		return nil, err
	}
	fs, _ := g.f.Stat()
	vs, _ := g.v.Stat()
	g.bytes = fs.Size() + vs.Size()
	foot := make([]byte, footerLen)
	if _, err := g.f.ReadAt(foot, fs.Size()-footerLen); err != nil || string(foot[44:]) != "ZLS1" {
		return nil, fmt.Errorf("zonelog: segment %d: bad footer", id)
	}
	u := func(i int) uint64 { return binary.LittleEndian.Uint64(foot[8*i:]) }
	tail := make([]byte, u(1)+u(2))
	if _, err := g.f.ReadAt(tail, int64(u(0))); err != nil || crc32.Checksum(tail, crcTable) != binary.LittleEndian.Uint32(foot[40:]) {
		return nil, fmt.Errorf("zonelog: segment %d: damaged index", id)
	}
	g.rows, g.maxSeq, g.bloom = u(3), u(4), tail[u(1):]
	for b := tail[:u(1)]; len(b) > 0; {
		n := int(binary.LittleEndian.Uint16(b))
		ref := pageRef{first: b[2 : 2+n]}
		b = b[2+n:]
		n = int(binary.LittleEndian.Uint16(b))
		ref.last, ref.off, ref.size = b[2:2+n], binary.LittleEndian.Uint64(b[2+n:]), binary.LittleEndian.Uint32(b[10+n:])
		ref.sum = make(sums, b[14+n])
		b = b[15+n:]
		for i := range ref.sum {
			ref.sum[i] = math.Float64frombits(binary.LittleEndian.Uint64(b[8*i:]))
		}
		b = b[8*len(ref.sum):]
		if len(g.index)%superPages == 0 {
			g.super = append(g.super, nil)
		}
		g.super[len(g.super)-1].add(ref.sum)
		g.index = append(g.index, ref)
	}
	return g, nil
}

func (g *segment) close(remove bool) {
	g.f.Close()
	g.v.Close()
	if remove {
		os.Remove(g.f.Name())
		os.Remove(g.v.Name())
	}
}

func segPath(dir string, id uint64, ext string) string {
	return fmt.Sprintf("%s/%08d.%s", dir, id, ext)
}

// segWriter builds a segment from rows given in key order.
type segWriter struct {
	f, v      *os.File
	bw, vw    *bufio.Writer
	off, voff uint64
	rows      []*row
	index     []byte
	bloom     []byte
	total     uint64
	maxSeq    uint64
	shared    int // shallowest boundary inside the current page
}

func newSegWriter(dir string, id, expectRows uint64) (*segWriter, error) {
	w := &segWriter{bloom: make([]byte, expectRows*bloomBits/8+8), shared: locLen * 8}
	var err error
	if w.f, err = os.Create(segPath(dir, id, "seg")); err != nil {
		return nil, err
	}
	if w.v, err = os.Create(segPath(dir, id, "val")); err != nil {
		return nil, err
	}
	w.bw, w.vw = bufio.NewWriterSize(w.f, 1<<20), bufio.NewWriterSize(w.v, 1<<20)
	return w, nil
}

// add appends a row. Rows of one key (a record and its retraction) stay in
// one page, so a seek never lands between them. A page ends at pageRows
// rows, or earlier, from a quarter full, where the keys cross a zone
// boundary shallower than any inside the page: the children of a large zone
// then start on page boundaries, and their sums need no page at all.
func (w *segWriter) add(r *row) error {
	if n := len(w.rows); n > 0 && !bytes.Equal(w.rows[n-1].key, r.key) {
		shared := sharedDepth(w.rows[n-1].key, r.key)
		if n >= pageRows || n >= pageRows/4 && shared < w.shared {
			if err := w.flushPage(); err != nil {
				return err
			}
			w.shared, shared = locLen*8, locLen*8
		}
		w.shared = min(w.shared, shared)
	}
	w.rows = append(w.rows, r)
	return nil
}

// sharedDepth is how many location characters two keys have in common; -1
// when they are in different collections.
func sharedDepth(a, b []byte) int {
	for i := range headLen - 1 {
		if x := a[i] ^ b[i]; x != 0 {
			return (8*i+bits.LeadingZeros8(x)-16+6)/6 - 1
		}
	}
	return locLen * 8
}

func (w *segWriter) flushPage() error {
	n, m, idBytes := len(w.rows), 0, 0
	var sum sums
	for _, r := range w.rows {
		m = max(m, len(r.metrics))
		idBytes += len(r.key) - headLen
		sum.addRow(r)
		bloomSet(w.bloom, hash64(r.key), true)
		w.maxSeq = max(w.maxSeq, r.seq)
	}
	p := &page{n: n, m: m}
	raw := make([]byte, pageHeader+n*(headLen+24)+8*n*m, pageHeader+n*(headLen+24)+8*n*m+idBytes+4)
	binary.LittleEndian.PutUint16(raw, uint16(n))
	raw[2] = byte(m)
	binary.LittleEndian.PutUint32(raw[4:], uint32(idBytes))
	binary.LittleEndian.PutUint64(raw[8:], w.voff)
	p.raw = raw
	p.flags = pageHeader + n*headLen
	p.nmet, p.idEnd = p.flags+n, p.flags+2*n
	p.seq, p.weight, p.valEnd, p.met = p.idEnd+2*n, p.idEnd+10*n, p.idEnd+18*n, p.idEnd+22*n
	idEnd, valEnd := 0, uint32(0)
	for i, r := range w.rows {
		copy(raw[pageHeader+i*headLen:], r.key[:headLen])
		raw[p.flags+i], raw[p.nmet+i] = r.flags, byte(len(r.metrics))
		idEnd += len(r.key) - headLen
		binary.LittleEndian.PutUint16(raw[p.idEnd+2*i:], uint16(idEnd))
		binary.LittleEndian.PutUint64(raw[p.seq+8*i:], r.seq)
		binary.LittleEndian.PutUint64(raw[p.weight+8*i:], math.Float64bits(r.weight))
		for c, v := range r.metrics {
			binary.LittleEndian.PutUint64(raw[p.met+8*(n*c+i):], math.Float64bits(v))
		}
		valEnd += uint32(len(r.payload))
		binary.LittleEndian.PutUint32(raw[p.valEnd+4*i:], valEnd)
		if _, err := w.vw.Write(r.payload); err != nil {
			return err
		}
	}
	for _, r := range w.rows {
		raw = append(raw, r.key[headLen:]...)
	}
	raw = binary.LittleEndian.AppendUint32(raw, crc32.Checksum(raw, crcTable))
	for _, key := range [][]byte{w.rows[0].key, w.rows[n-1].key} {
		w.index = binary.LittleEndian.AppendUint16(w.index, uint16(len(key)))
		w.index = append(w.index, key...)
	}
	w.index = binary.LittleEndian.AppendUint64(w.index, w.off)
	w.index = binary.LittleEndian.AppendUint32(w.index, uint32(len(raw)))
	w.index = append(w.index, byte(len(sum)))
	for _, v := range sum {
		w.index = binary.LittleEndian.AppendUint64(w.index, math.Float64bits(v))
	}
	w.off, w.voff, w.total = w.off+uint64(len(raw)), w.voff+uint64(valEnd), w.total+uint64(n)
	w.rows = w.rows[:0]
	_, err := w.bw.Write(raw)
	return err
}

// finish writes index, filter and footer and syncs both files.
func (w *segWriter) finish(sync bool) error {
	if len(w.rows) > 0 {
		if err := w.flushPage(); err != nil {
			return err
		}
	}
	foot := make([]byte, footerLen)
	for i, v := range []uint64{w.off, uint64(len(w.index)), uint64(len(w.bloom)), w.total, w.maxSeq} {
		binary.LittleEndian.PutUint64(foot[8*i:], v)
	}
	tail := append(w.index, w.bloom...)
	binary.LittleEndian.PutUint32(foot[40:], crc32.Checksum(tail, crcTable))
	copy(foot[44:], "ZLS1")
	w.bw.Write(tail)
	w.bw.Write(foot)
	for _, step := range []func() error{w.bw.Flush, w.vw.Flush} {
		if err := step(); err != nil {
			return err
		}
	}
	for _, f := range []*os.File{w.f, w.v} {
		if sync {
			if err := f.Sync(); err != nil {
				return err
			}
		}
		if err := f.Close(); err != nil {
			return err
		}
	}
	return nil
}
