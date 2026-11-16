package zonelog

import (
	"errors"
	"io"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"
)

// memFS is a disk that can lose power. A file keeps what was written to it
// and how much of that a File.Sync made durable; the directory keeps its
// names and what they were at the last FS.Sync. crash returns the disk as it
// would be found afterwards.
type memFS struct {
	mu      sync.Mutex
	files   map[string]*memFile
	durable map[string]*memFile
	ops     int // creations, writes, syncs, renames and removals so far
	failAt  int // the power goes off at this op (0: never)
	bytes   map[string]int64
	held    chan struct{} // closed when the next File.Sync starts waiting
	release chan struct{}
}

type memFile struct {
	data   []byte
	synced int
}

type memHandle struct {
	fs   *memFS
	f    *memFile
	name string
}

var errPowerOff = errors.New("memfs: power is off")

func newMemFS() *memFS {
	return &memFS{files: map[string]*memFile{}, durable: map[string]*memFile{}, bytes: map[string]int64{}}
}

// op counts one change to the disk and refuses it once the power is off.
func (fs *memFS) op() error {
	fs.ops++
	if fs.failAt > 0 && fs.ops >= fs.failAt {
		return errPowerOff
	}
	return nil
}

func (fs *memFS) Create(name string) (File, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if err := fs.op(); err != nil {
		return nil, err
	}
	fs.files[name] = &memFile{}
	return &memHandle{fs, fs.files[name], name}, nil
}

func (fs *memFS) Open(name string) (File, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.files[name] == nil {
		return nil, errors.New("memfs: no file " + name)
	}
	return &memHandle{fs, fs.files[name], name}, nil
}

func (fs *memFS) Rename(from, to string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if err := fs.op(); err != nil {
		return err
	}
	fs.files[to] = fs.files[from]
	delete(fs.files, from)
	return nil
}

func (fs *memFS) Remove(name string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if err := fs.op(); err != nil {
		return err
	}
	delete(fs.files, name)
	return nil
}

func (fs *memFS) List() ([]string, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	var names []string
	for name := range fs.files {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

func (fs *memFS) Sync() error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if err := fs.op(); err != nil {
		return err
	}
	fs.durable = map[string]*memFile{}
	for name, f := range fs.files {
		fs.durable[name] = f
	}
	return nil
}

func (h *memHandle) ReadAt(p []byte, off int64) (int, error) {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if off >= int64(len(h.f.data)) {
		return 0, io.EOF
	}
	if n := copy(p, h.f.data[off:]); n < len(p) {
		return n, io.EOF
	}
	return len(p), nil
}

func (h *memHandle) Write(p []byte) (int, error) {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if err := h.fs.op(); err != nil {
		return 0, err
	}
	h.f.data = append(h.f.data, p...)
	h.fs.bytes[h.name[strings.LastIndexByte(h.name, '.'):]] += int64(len(p))
	return len(p), nil
}

func (h *memHandle) Sync() error {
	h.fs.mu.Lock()
	if held := h.fs.held; held != nil {
		h.fs.held = nil
		h.fs.mu.Unlock()
		close(held)
		<-h.fs.release
		h.fs.mu.Lock()
	}
	defer h.fs.mu.Unlock()
	if err := h.fs.op(); err != nil {
		return err
	}
	h.f.synced = len(h.f.data)
	return nil
}

func (h *memHandle) Close() error { return nil }

func (h *memHandle) Size() (int64, error) {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	return int64(len(h.f.data)), nil
}

// written is the bytes written so far to files with this extension.
func (fs *memFS) written(ext string) int64 {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.bytes[ext]
}

// size is what the files ending in ext hold now.
func (fs *memFS) size(ext string) (n int64) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	for name, f := range fs.files {
		if strings.HasSuffix(name, ext) {
			n += int64(len(f.data))
		}
	}
	return n
}

// holdSync makes the next File.Sync wait until fs.release is closed. The
// returned channel is closed when that Sync is waiting.
func (fs *memFS) holdSync() chan struct{} {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.held, fs.release = make(chan struct{}), make(chan struct{})
	return fs.held
}

// crash returns the disk after a power cut. Names are those of the last
// FS.Sync: a creation, rename or removal after it is lost. A file keeps its
// synced bytes; with torn set it also keeps a random part of the bytes
// written since, ending in garbage (a page half written).
func (fs *memFS) crash(rng *rand.Rand, torn bool) *memFS {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	after := newMemFS()
	for name, f := range fs.durable {
		data := append([]byte(nil), f.data[:f.synced]...)
		if rest := f.data[f.synced:]; torn && len(rest) > 0 {
			data = append(data, rest[:rng.Intn(len(rest)+1)]...)
			for i := len(data) - rng.Intn(min(len(data)-f.synced, 8)+1); i < len(data); i++ {
				data[i] = byte(rng.Intn(256))
			}
		}
		after.files[name] = &memFile{data: data, synced: len(data)}
		after.durable[name] = after.files[name]
	}
	return after
}

// writeUntilPowerOff applies the crash workload from batch from until an
// Apply fails or count batches are in, and returns the last one acknowledged.
func writeUntilPowerOff(fs *memFS, from, count int) (acked int) {
	opt := crashOptions
	opt.FS = fs
	acked = from - 1
	s, err := Open("", opt)
	if err != nil {
		return acked
	}
	for i := from; i < from+count; i++ {
		if err := s.Apply(crashBatch(i)); err != nil {
			break
		}
		acked = i
	}
	s.work.Wait()
	return acked
}

// AUTH-4. The power goes off at a random change to the disk: during an
// append, a flush, a merge, a manifest rename, a log rotation, or the open
// itself. What was not synced is lost or torn, and a rename without a
// directory sync is undone. The store reopens to a whole number of batches
// that includes every acknowledged one; then it takes more writes and loses
// power again.
func TestPowerLossKeepsAcknowledgedBatches(t *testing.T) {
	const batches = 500
	dry := newMemFS()
	if acked := writeUntilPowerOff(dry, 0, batches); acked != batches-1 {
		t.Fatalf("dry run stopped at %d", acked)
	}
	rounds := 60
	if testing.Short() {
		rounds = 10
	}
	rng := rand.New(rand.NewSource(11))
	opt := crashOptions
	for round := range rounds {
		fs := newMemFS()
		fs.failAt = 1 + rng.Intn(dry.ops)
		acked := writeUntilPowerOff(fs, 0, batches)
		for again := range 3 {
			opt.FS = fs.crash(rng, (round+again)%2 == 1)
			p := reopenAndCheck(t, "", opt, acked)
			fs = opt.FS.(*memFS)
			fs.failAt = fs.ops + 1 + rng.Intn(dry.ops/4)
			acked = max(p, writeUntilPowerOff(fs, p+1, batches/4))
		}
	}
}
