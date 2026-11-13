package zonelog

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"math/bits"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

var ErrConflict = errors.New("zonelog: request id reused for a different mutation")

// Options bound what the store keeps in memory and in the log. Zero values
// take the defaults.
type Options struct {
	MemBytes   int   // memtable size that starts a flush (32 MB)
	CacheBytes int   // page cache (64 MB)
	LogRetain  int64 // bytes of already flushed log kept for retries and replay (64 MB)
	Window     int   // request ids remembered for retries (262144)
	NoSync     bool  // benchmarks only: no fsync
}

type Mutation struct {
	RequestID string
	Record    Record
}

// Result of one mutation. Applied is false for a retry: Seq is then the seq
// of the first write. Previous is the live record this write replaced,
// without its payload.
type Result struct {
	Seq      uint64
	Applied  bool
	Previous *Record
}

type receipt struct{ seq, digest uint64 }

type logFile struct {
	path        string
	first, last uint64 // seqs; last is 0 while the file is empty
	size        int64
}

// Store is one node's records. mu guards the memtables, the segment list and
// the counters; syncMu serialises log writes, so one fsync covers every
// mutation appended while the previous fsync ran.
type Store struct {
	dir string
	opt Options

	mu       sync.RWMutex
	flushed  *sync.Cond
	mem, imm *skiplist
	segs     []*segment // oldest first
	cols     map[string]uint16
	colNames []string
	seq      uint64 // last assigned
	durable  uint64 // last seq held by a segment
	nextFile uint64
	pending  []byte // frames not yet written to the log
	recent   map[uint64]receipt
	ring     []uint64
	ringAt   int
	working  bool
	work     sync.WaitGroup
	cache    *cache
	err      error

	syncMu sync.Mutex
	logs   []logFile
	log    *os.File
	synced uint64
}

type manifest struct {
	Next        uint64
	Durable     uint64
	Segments    []uint64
	Collections []string
}

func Open(dir string, opt Options) (*Store, error) {
	if opt.MemBytes == 0 {
		opt.MemBytes = 32 << 20
	}
	if opt.CacheBytes == 0 {
		opt.CacheBytes = 64 << 20
	}
	if opt.LogRetain == 0 {
		opt.LogRetain = 64 << 20
	}
	if opt.Window == 0 {
		opt.Window = 1 << 18
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	s := &Store{dir: dir, opt: opt, mem: newSkiplist(), cols: map[string]uint16{}, nextFile: 1}
	s.flushed = sync.NewCond(&s.mu)
	s.recent, s.ring, s.cache = map[uint64]receipt{}, make([]uint64, opt.Window), newCache(opt.CacheBytes)
	var m manifest
	if raw, err := os.ReadFile(filepath.Join(dir, "MANIFEST")); err == nil {
		if err := json.Unmarshal(raw, &m); err != nil {
			return nil, fmt.Errorf("zonelog: manifest: %w", err)
		}
		s.nextFile, s.durable, s.seq, s.colNames = m.Next, m.Durable, m.Durable, m.Collections
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	for i, name := range s.colNames {
		s.cols[name] = uint16(i)
	}
	known := map[string]bool{}
	for _, id := range m.Segments {
		g, err := openSegment(dir, id)
		if err != nil {
			return nil, err
		}
		s.segs = append(s.segs, g)
		known[filepath.Base(g.f.Name())], known[filepath.Base(g.v.Name())] = true, true
	}
	// A segment file the manifest does not name is a flush, a merge or an
	// ingest that did not commit.
	names, _ := filepath.Glob(filepath.Join(dir, "*.*"))
	for _, name := range names {
		if ext := filepath.Ext(name); (ext == ".seg" || ext == ".val" || ext == ".tmp") && !known[filepath.Base(name)] {
			os.Remove(name)
		}
	}
	if err := s.recover(); err != nil {
		return nil, err
	}
	return s, nil
}

// recover replays the log. Every whole frame feeds the retry window; frames
// after the durable seq also rebuild the memtable. The first frame that is
// short or fails its CRC ends the log: it and what follows were never
// acknowledged.
func (s *Store) recover() error {
	names, _ := filepath.Glob(filepath.Join(s.dir, "*.log"))
	sort.Strings(names)
	for i, name := range names {
		raw, err := os.ReadFile(name)
		if err != nil {
			return err
		}
		lf := logFile{path: name}
		fmt.Sscanf(filepath.Base(name), "%d", &lf.first)
		good := 0
		for b := raw; len(b) >= 8; {
			n := int(binary.LittleEndian.Uint32(b))
			if len(b) < 8+n || crc32.Checksum(b[8:8+n], crcTable) != binary.LittleEndian.Uint32(b[4:]) {
				break
			}
			first, err := s.readFrame(b[8:8+n], func(seq uint64, request []byte, r *row) error {
				s.remember(hash64(request), receipt{seq, digest(r)})
				lf.last, s.seq = seq, max(s.seq, seq)
				if seq <= s.durable {
					return nil
				}
				_, _, err := s.put(r)
				return err
			})
			if err != nil {
				return err
			}
			if first == 0 {
				break
			}
			b, good = b[8+n:], good+8+n
		}
		lf.size = int64(good)
		if good < len(raw) {
			// A torn tail. Later files cannot exist: a file starts only
			// after the one before it is synced.
			if err := os.Truncate(name, lf.size); err != nil {
				return err
			}
			for _, later := range names[i+1:] {
				os.Remove(later)
			}
			s.logs = append(s.logs, lf)
			break
		}
		s.logs = append(s.logs, lf)
	}
	s.synced = s.seq
	return s.openLog(s.seq + 1)
}

// openLog starts a new log file named by the first seq it will hold.
func (s *Store) openLog(first uint64) (err error) {
	if s.log != nil {
		s.log.Close()
	}
	lf := logFile{path: fmt.Sprintf("%s/%020d.log", s.dir, first), first: first}
	if n := len(s.logs); n > 0 && s.logs[n-1].last == 0 {
		lf, s.logs = s.logs[n-1], s.logs[:n-1]
	}
	s.log, err = os.OpenFile(lf.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	s.logs = append(s.logs, lf)
	if err == nil && !s.opt.NoSync {
		err = syncDir(s.dir)
	}
	return err
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// A frame is one atomic batch:
//
//	u32 body bytes | u32 CRC-32C of the body | body
//	body: u64 first seq | u32 count | count × (u16 request bytes | request |
//	      u16 key bytes | key | IXR1 value)
func appendMutation(b []byte, request string, r *row) []byte {
	b = binary.LittleEndian.AppendUint16(b, uint16(len(request)))
	b = append(b, request...)
	b = binary.LittleEndian.AppendUint16(b, uint16(len(r.key)))
	b = append(b, r.key...)
	return appendValue(b, r)
}

func (s *Store) readFrame(b []byte, visit func(seq uint64, request []byte, r *row) error) (first uint64, err error) {
	if len(b) < 12 {
		return 0, nil
	}
	first = binary.LittleEndian.Uint64(b)
	count := binary.LittleEndian.Uint32(b[8:])
	b = b[12:]
	for i := range count {
		n := int(binary.LittleEndian.Uint16(b))
		request := b[2 : 2+n]
		k := int(binary.LittleEndian.Uint16(b[2+n:]))
		r := &row{key: bytes.Clone(b[4+n : 4+n+k]), seq: first + uint64(i)}
		used := readValue(b[4+n+k:], r)
		if used == 0 {
			return 0, fmt.Errorf("zonelog: damaged frame body")
		}
		b = b[4+n+k+used:]
		if err := visit(r.seq, request, r); err != nil {
			return 0, err
		}
	}
	return first, nil
}

func digest(r *row) uint64 {
	return hash64(r.key, appendValue(nil, &row{flags: r.flags, weight: r.weight, metrics: r.metrics}), r.payload)
}

func (s *Store) remember(request uint64, rc receipt) {
	delete(s.recent, s.ring[s.ringAt])
	s.ring[s.ringAt], s.recent[request] = request, rc
	s.ringAt = (s.ringAt + 1) % len(s.ring)
}

// collection returns the number of a collection, writing the manifest first
// when it is new: keys in the log name collections by number.
func (s *Store) collection(name string, create bool) (uint16, bool, error) {
	if n, ok := s.cols[name]; ok || !create {
		return n, ok, nil
	}
	s.colNames = append(s.colNames, name)
	s.cols[name] = uint16(len(s.colNames) - 1)
	return s.cols[name], true, s.writeManifest()
}

func (s *Store) writeManifest() error {
	m := manifest{Next: s.nextFile, Durable: s.durable, Collections: s.colNames}
	for _, g := range s.segs {
		m.Segments = append(m.Segments, g.id)
	}
	raw, _ := json.Marshal(m)
	tmp := filepath.Join(s.dir, "MANIFEST.tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err = f.Write(raw); err == nil && !s.opt.NoSync {
		err = f.Sync()
	}
	f.Close()
	if err == nil {
		err = os.Rename(tmp, filepath.Join(s.dir, "MANIFEST"))
	}
	if err == nil && !s.opt.NoSync {
		err = syncDir(s.dir)
	}
	return err
}

// lookup returns the newest stored version of key, tombstones included.
func (s *Store) lookup(key []byte) (*row, error) {
	for _, l := range []*skiplist{s.mem, s.imm} {
		if l != nil {
			if r := l.get(key); r != nil {
				return r, nil
			}
		}
	}
	for i := len(s.segs) - 1; i >= 0; i-- {
		if r, err := s.segs[i].get(s.cache, key); r != nil || err != nil {
			return r, err
		}
	}
	return nil, nil
}

// unchanged reports whether writing r over prev would change nothing: the
// same bytes, or a delete of a record that does not exist. That is how a
// retry from beyond the window is recognised.
func unchanged(prev, r *row) (bool, error) {
	if prev == nil {
		return r.flags&flagDeleted != 0, nil
	}
	size := len(prev.payload)
	if prev.src != nil {
		size = int(prev.vlen)
	}
	if prev.flags != r.flags || prev.weight != r.weight || len(prev.metrics) != len(r.metrics) || size != len(r.payload) {
		return false, nil
	}
	if prev.src != nil {
		if err := prev.src.payload(prev); err != nil {
			return false, err
		}
	}
	return digest(prev) == digest(r), nil
}

// put places a row in the memtable unless it changes nothing. When an older
// version sits outside the memtable the row carries its retraction, so sums
// stay additive.
func (s *Store) put(r *row) (prev *row, same bool, err error) {
	if prev, err = s.lookup(r.key); err != nil {
		return nil, false, err
	}
	if same, err = unchanged(prev, r); same || err != nil {
		return prev, same, err
	}
	if cur := s.mem.get(r.key); cur != nil {
		r.old = cur.old
	} else if prev != nil {
		r.old = prev.retraction(r.seq)
	}
	s.mem.put(r)
	return prev, false, nil
}

// Apply commits a batch: all of it or none of it survives a crash, and it is
// on disk when Apply returns. A retry of a request id inside the window, or
// of a mutation that equals the stored record, changes nothing.
func (s *Store) Apply(batch []Mutation) ([]Result, error) {
	out := make([]Result, len(batch))
	s.mu.Lock()
	for s.err == nil && s.mem.bytes >= s.opt.MemBytes {
		if s.imm == nil {
			s.imm, s.mem = s.mem, newSkiplist()
			s.startWork()
			break
		}
		s.flushed.Wait() // back-pressure: the previous memtable is still being written
	}
	if s.err != nil {
		s.mu.Unlock()
		return nil, s.err
	}
	// Check the whole batch before placing any of it.
	rows := make([]*row, len(batch))
	for i, m := range batch {
		col, _, err := s.collection(m.Record.Collection, true)
		var key []byte
		if err == nil {
			key, err = makeKey(col, m.Record.Location, m.Record.ID)
		}
		if err == nil && (len(m.Record.Metrics) > 255 || len(m.RequestID) >= 1<<16) {
			err = fmt.Errorf("zonelog: mutation %d: too many metrics or request id too long", i)
		}
		r := &row{key: key, weight: m.Record.Weight, metrics: m.Record.Metrics, payload: m.Record.Payload}
		switch {
		case m.Record.Deleted:
			r.flags, r.weight, r.metrics, r.payload = flagDeleted, 0, nil, nil
		case r.weight == 0:
			r.weight = 1
		}
		if len(r.payload) > 0 {
			r.flags |= flagPayload
		}
		if rc, ok := s.recent[hash64([]byte(m.RequestID))]; err == nil && ok {
			if rc.digest != digest(r) {
				err = ErrConflict
			}
			out[i].Seq, r = rc.seq, nil
		}
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		rows[i] = r
	}
	frame := make([]byte, 20, 256)
	first, count := s.seq+1, uint32(0)
	for i, r := range rows {
		if r == nil {
			continue // a retry inside the window
		}
		r.seq = s.seq + 1
		prev, same, err := s.put(r)
		if err != nil {
			s.err = err
			s.mu.Unlock()
			return nil, err
		}
		if same {
			if prev != nil {
				out[i].Seq = prev.seq
			}
			continue
		}
		s.seq++
		count++
		s.remember(hash64([]byte(batch[i].RequestID)), receipt{r.seq, digest(r)})
		frame = appendMutation(frame, batch[i].RequestID, r)
		out[i] = Result{Seq: r.seq, Applied: true}
		if prev != nil && prev.live() {
			old := s.record(prev)
			old.Payload = nil
			out[i].Previous = &old
		}
	}
	if count > 0 {
		binary.LittleEndian.PutUint32(frame, uint32(len(frame)-8))
		binary.LittleEndian.PutUint64(frame[8:], first)
		binary.LittleEndian.PutUint32(frame[16:], count)
		binary.LittleEndian.PutUint32(frame[4:], crc32.Checksum(frame[8:], crcTable))
		s.pending = append(s.pending, frame...)
	}
	upto := s.seq
	s.mu.Unlock()
	return out, s.sync(upto)
}

// sync makes the log durable through seq upto. Whoever holds syncMu writes
// everything pending, so callers that waited find their seq already synced.
func (s *Store) sync(upto uint64) error {
	s.syncMu.Lock()
	defer s.syncMu.Unlock()
	s.mu.Lock()
	buf, last, durable, err := s.pending, s.seq, s.durable, s.err
	if s.synced < upto {
		s.pending = nil
	}
	s.mu.Unlock()
	if err != nil || s.synced >= upto || len(buf) == 0 {
		return err
	}
	at := &s.logs[len(s.logs)-1]
	if _, err = s.log.Write(buf); err == nil && !s.opt.NoSync {
		err = s.log.Sync()
	}
	if err != nil {
		s.mu.Lock()
		s.err = err
		s.mu.Unlock()
		return err
	}
	at.size, at.last, s.synced = at.size+int64(len(buf)), last, last
	if at.size < min(16<<20, s.opt.LogRetain/4) {
		return nil
	}
	// Start a new file, then drop the oldest ones that a segment covers,
	// keeping LogRetain bytes of them for retries and handoff replay.
	if err := s.openLog(last + 1); err != nil {
		return err
	}
	total := int64(0)
	for _, lf := range s.logs {
		total += lf.size
	}
	for len(s.logs) > 1 && s.logs[0].last <= durable && total-s.logs[0].size >= s.opt.LogRetain {
		total -= s.logs[0].size
		os.Remove(s.logs[0].path)
		s.logs = s.logs[1:]
	}
	return nil
}

// startWork runs flushes and merges until there are none left, then stops:
// an idle store has no goroutine and no timer. mu must be held.
func (s *Store) startWork() {
	if s.working {
		return
	}
	s.working = true
	s.work.Add(1)
	go func() {
		defer s.work.Done()
		for {
			s.mu.Lock()
			imm, lo, hi := s.imm, 0, 0
			if imm == nil {
				lo, hi = s.mergeable()
			}
			if s.err != nil || imm == nil && lo == hi {
				s.working = false
				s.flushed.Broadcast()
				s.mu.Unlock()
				return
			}
			id, inputs := s.nextFile, s.segs[lo:hi:hi]
			s.nextFile++
			s.mu.Unlock()

			var srcs []iter
			var rows uint64
			var err error
			if imm != nil {
				srcs, rows = []iter{imm.from(nil)}, uint64(2*imm.rows)
			}
			for i := len(inputs) - 1; i >= 0 && err == nil; i-- {
				var it *segIter
				it, err = inputs[i].from(s.cache, pos{}, true)
				srcs, rows = append(srcs, it), rows+inputs[i].rows
			}
			var g *segment
			if err == nil {
				// Tombstones end when the merge reaches the oldest segment.
				g, err = s.build(id, srcs, rows, imm == nil && lo == 0)
			}

			s.mu.Lock()
			if err != nil {
				s.err = err
			} else if imm != nil {
				s.segs, s.durable, s.imm = append(s.segs, g), imm.maxSeq, nil
				s.err = s.writeManifest()
			} else {
				s.segs = append(append(append([]*segment(nil), s.segs[:lo]...), g), s.segs[hi:]...)
				s.err = s.writeManifest()
				for _, old := range inputs {
					old.close(s.err == nil)
				}
			}
			s.flushed.Broadcast()
			s.mu.Unlock()
		}
	}()
}

// mergeable picks segments [lo, hi) to merge: four or more neighbours of
// the same size class, where a class is a factor of four. Each record is
// then rewritten about log4(data / memtable) times.
func (s *Store) mergeable() (lo, hi int) {
	class := func(g *segment) int { return bits.Len64(uint64(g.bytes)/uint64(s.opt.MemBytes/2+1)) / 2 }
	for hi = len(s.segs); hi > 0; hi = lo {
		for lo = hi - 1; lo > 0 && class(s.segs[lo-1]) == class(s.segs[hi-1]); lo-- {
		}
		if hi-lo >= 4 {
			return lo, hi
		}
	}
	return 0, 0
}

// eachKey merges sources given newest first and calls visit once per key
// with its versions, newest first: records (and tombstones) in real, their
// retractions in retract.
func eachKey(srcs []iter, visit func(real, retract []*row) (bool, error)) error {
	var real, retract []*row
	for {
		var key []byte
		for _, it := range srcs {
			if r := it.row(); r != nil && (key == nil || bytes.Compare(r.key, key) < 0) {
				key = r.key
			}
		}
		if key == nil {
			return nil
		}
		real, retract = real[:0], retract[:0]
		for _, it := range srcs {
			for r := it.row(); r != nil && bytes.Equal(r.key, key); r = it.row() {
				if r.flags&flagRetract != 0 {
					retract = append(retract, r)
				} else {
					real = append(real, r)
				}
				if err := it.next(); err != nil {
					return err
				}
			}
		}
		if more, err := visit(real, retract); !more || err != nil {
			return err
		}
	}
}

// build writes one segment from sources. Of each key it keeps the newest
// version. Version i+1 was written with the retraction of version i, so with
// n versions in hand the newest n-1 retractions cancel versions that are in
// hand too; one more means an older version lives in a segment outside this
// merge, and that retraction stays.
func (s *Store) build(id uint64, srcs []iter, rows uint64, dropTombstones bool) (*segment, error) {
	w, err := newSegWriter(s.dir, id, rows)
	if err != nil {
		return nil, err
	}
	err = eachKey(srcs, func(real, retract []*row) (bool, error) {
		outside := len(retract) >= len(real)
		if len(real) > 0 && (outside || !dropTombstones || real[0].flags&flagDeleted == 0) {
			if err := w.add(real[0]); err != nil {
				return false, err
			}
		}
		if outside && len(retract) > 0 {
			return true, w.add(retract[len(retract)-1])
		}
		return true, nil
	})
	if err == nil {
		err = w.finish(!s.opt.NoSync)
	}
	if err == nil && !s.opt.NoSync {
		err = syncDir(s.dir)
	}
	if err != nil {
		return nil, err
	}
	return openSegment(s.dir, id)
}

// Flush writes the memtable to a segment and waits for merges to settle.
func (s *Store) Flush() error {
	s.mu.Lock()
	for s.err == nil && (s.imm != nil || s.working || s.mem.rows > 0) {
		if s.imm == nil && s.mem.rows > 0 {
			s.imm, s.mem = s.mem, newSkiplist()
		}
		s.startWork()
		s.flushed.Wait()
	}
	defer s.mu.Unlock()
	return s.err
}

// Close stops background work and closes the files. The memtable stays in
// the log and is rebuilt by the next Open.
func (s *Store) Close() error {
	s.work.Wait()
	err := s.sync(^uint64(0))
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, g := range s.segs {
		g.close(false)
	}
	s.log.Close()
	if s.err == nil {
		s.err = errors.New("zonelog: closed")
	}
	return err
}

// Stats is what the store holds on disk and in memory.
type Stats struct {
	Segments, Logs int
	SegmentBytes   int64
	LogBytes       int64
	Rows           uint64 // rows in segments, retractions and tombstones included
	IndexBytes     int    // page index and filters held in memory
	Memtable       int
}

func (s *Store) Stats() Stats {
	s.syncMu.Lock()
	out := Stats{Logs: len(s.logs)}
	for _, lf := range s.logs {
		out.LogBytes += lf.size
	}
	s.syncMu.Unlock()
	s.mu.RLock()
	defer s.mu.RUnlock()
	out.Segments, out.Memtable = len(s.segs), s.mem.bytes
	for _, g := range s.segs {
		out.SegmentBytes, out.Rows = out.SegmentBytes+g.bytes, out.Rows+g.rows
		out.IndexBytes += len(g.bloom)
		for _, ref := range g.index {
			out.IndexBytes += len(ref.first) + 8*len(ref.sum) + 64
		}
	}
	return out
}
