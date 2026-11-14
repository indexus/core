// Package boltread reads a bbolt (go.etcd.io/bbolt, format version 2) file
// without bbolt: read only, no mmap, no lock, no freelist. It is what the
// migration of old stores and `localdata -export` need — open, buckets,
// nested and inline buckets, Get and ForEach in key order — so that bbolt
// can leave the module. The file must not be written while it is read
// (a stopped node); a torn or corrupt file returns an error, never a panic.
//
// Layout (bbolt internal/common): every page starts with a 16-byte header
// (id u64, flags u16, count u16, overflow u32). Pages 0 and 1 are metas; the
// valid one with the higher txid wins. Branch elements are 16 bytes (pos
// u32, ksize u32, child pgid u64), leaf elements 16 bytes (flags u32, pos
// u32, ksize u32, vsize u32); pos is relative to the element. A bucket value
// is (root pgid u64, sequence u64), followed by the bucket's own page when
// root is 0 (inline bucket). Integers are little endian (amd64, arm64).
package boltread

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/fnv"
	"io"
	"os"
)

const (
	magic        = 0xED0CDAED
	version      = 2
	headerSize   = 16
	elementSize  = 16
	bucketHeader = 16
	branchFlag   = 0x01
	leafFlag     = 0x02
	bucketLeaf   = 0x01
	maxDepth     = 64
)

// ErrCorrupt reports a file that is not a readable bbolt file.
var ErrCorrupt = errors.New("boltread: corrupt or unsupported bbolt file")

var le = binary.LittleEndian

type DB struct {
	f        *os.File
	size     int64
	pageSize int64
	root     *Bucket

	highWater uint64 // first page never allocated
}

// Bucket is a read-only view of one bucket (the root bucket holds the
// top-level buckets).
type Bucket struct {
	db     *DB
	root   uint64
	inline []byte // the bucket's page when root is 0
}

func Open(path string) (*DB, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	db, err := open(f)
	if err != nil {
		f.Close()
		return nil, err
	}
	return db, nil
}

func (db *DB) Close() error { return db.f.Close() }

// Bucket returns the top-level bucket name, or nil when there is none.
func (db *DB) Bucket(name []byte) (*Bucket, error) { return db.root.Bucket(name) }

// ForEach visits the top-level buckets (v is always nil for them).
func (db *DB) ForEach(fn func(k, v []byte) error) error { return db.root.ForEach(fn) }

func open(f *os.File) (*DB, error) {
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	db := &DB{f: f, size: st.Size()}
	// Page 0 says the page size; when it is torn, find page 1 at the usual sizes.
	first := make([]byte, 4096)
	n, err := f.ReadAt(first, 0)
	if err != nil && err != io.EOF {
		return nil, err
	}
	m0, ok0 := parseMeta(first[:n])
	var m1 meta
	ok1 := false
	sizes := []int64{1024, 2048, 4096, 8192, 16384, 32768, 65536}
	if ok0 {
		sizes = []int64{m0.pageSize}
	}
	for _, size := range sizes {
		buf := make([]byte, headerSize+meta1Size)
		if n, _ := f.ReadAt(buf, size); n == len(buf) {
			if m1, ok1 = parseMeta(buf); ok1 && m1.pageSize == size {
				break
			}
			ok1 = false
		}
	}
	m := m0
	switch {
	case ok0 && ok1 && m1.txid > m0.txid, !ok0 && ok1:
		m = m1
	case !ok0:
		return nil, ErrCorrupt
	}
	db.pageSize, db.highWater = m.pageSize, m.pgid
	db.root = &Bucket{db: db, root: m.root}
	return db, nil
}

type meta struct {
	pageSize int64
	root     uint64
	pgid     uint64
	txid     uint64
}

// magic, version, pageSize, flags (4 x u32), root bucket (2 x u64),
// freelist, pgid, txid (u64), then the fnv64a checksum of all that.
const meta1Size = 16 + 16 + 24 + 8

func parseMeta(page []byte) (meta, bool) {
	if len(page) < headerSize+meta1Size {
		return meta{}, false
	}
	b := page[headerSize : headerSize+meta1Size]
	h := fnv.New64a()
	h.Write(b[:meta1Size-8])
	if le.Uint32(b) != magic || le.Uint32(b[4:]) != version || le.Uint64(b[meta1Size-8:]) != h.Sum64() {
		return meta{}, false
	}
	size := int64(le.Uint32(b[8:]))
	if size < 512 || size > 1<<20 {
		return meta{}, false
	}
	return meta{pageSize: size, root: le.Uint64(b[16:]), pgid: le.Uint64(b[40:]), txid: le.Uint64(b[48:])}, true
}

// page reads page id with its overflow pages.
func (db *DB) page(id uint64) ([]byte, error) {
	off := int64(id) * db.pageSize
	if id < 2 || off/db.pageSize != int64(id) || off+db.pageSize > db.size {
		return nil, ErrCorrupt
	}
	p := make([]byte, db.pageSize)
	if _, err := db.f.ReadAt(p, off); err != nil {
		return nil, err
	}
	if le.Uint64(p) != id {
		return nil, ErrCorrupt
	}
	if overflow := int64(le.Uint32(p[12:])); overflow > 0 {
		if overflow > (db.size-off)/db.pageSize-1 {
			return nil, ErrCorrupt
		}
		p = append(p, make([]byte, overflow*db.pageSize)...)
		if _, err := db.f.ReadAt(p[db.pageSize:], off+db.pageSize); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// slice returns p[at:at+n], checked.
func slice(p []byte, at, n uint64) ([]byte, error) {
	if at > uint64(len(p)) || n > uint64(len(p))-at {
		return nil, ErrCorrupt
	}
	return p[at : at+n : at+n], nil
}

// node is one parsed page: its flags and element count, checked.
func node(p []byte) (flags uint16, count int, err error) {
	if len(p) < headerSize {
		return 0, 0, ErrCorrupt
	}
	flags, count = le.Uint16(p[8:]), int(le.Uint16(p[10:]))
	if (flags != branchFlag && flags != leafFlag) || headerSize+count*elementSize > len(p) {
		return 0, 0, ErrCorrupt
	}
	return flags, count, nil
}

// branch returns the key and child of element i.
func branch(p []byte, i int) ([]byte, uint64, error) {
	e := uint64(headerSize + i*elementSize)
	k, err := slice(p, e+uint64(le.Uint32(p[e:])), uint64(le.Uint32(p[e+4:])))
	return k, le.Uint64(p[e+8:]), err
}

// leaf returns the flags, key and value of element i.
func leaf(p []byte, i int) (uint32, []byte, []byte, error) {
	e := uint64(headerSize + i*elementSize)
	at, ksize, vsize := e+uint64(le.Uint32(p[e+4:])), uint64(le.Uint32(p[e+8:])), uint64(le.Uint32(p[e+12:]))
	k, err := slice(p, at, ksize)
	if err != nil {
		return 0, nil, nil, err
	}
	v, err := slice(p, at+ksize, vsize)
	return le.Uint32(p[e:]), k, v, err
}

func (b *Bucket) rootPage() ([]byte, error) {
	if b.root == 0 {
		return b.inline, nil
	}
	return b.db.page(b.root)
}

// walk visits the leaf elements in key order, from the first key >= from
// (all when from is nil); fn returns false to stop.
func (b *Bucket) walk(from []byte, fn func(flags uint32, k, v []byte) (bool, error)) error {
	p, err := b.rootPage()
	if err != nil {
		return err
	}
	budget := b.db.size / b.db.pageSize // a page is read once per walk, or the file loops
	_, err = b.walkPage(p, from, 0, &budget, fn)
	return err
}

func (b *Bucket) walkPage(p, from []byte, depth int, budget *int64, fn func(uint32, []byte, []byte) (bool, error)) (bool, error) {
	flags, count, err := node(p)
	if err != nil || depth > maxDepth || *budget < 0 {
		return false, ErrCorrupt
	}
	*budget--
	if flags == leafFlag {
		for i := 0; i < count; i++ {
			f, k, v, err := leaf(p, i)
			if err != nil {
				return false, err
			}
			if from != nil && bytes.Compare(k, from) < 0 {
				continue
			}
			if more, err := fn(f, k, v); !more || err != nil {
				return false, err
			}
		}
		return true, nil
	}
	if b.root == 0 {
		return false, ErrCorrupt // an inline bucket is a single leaf
	}
	start := 0
	for i := 1; from != nil && i < count; i++ { // last child whose first key <= from
		k, _, err := branch(p, i)
		if err != nil {
			return false, err
		}
		if bytes.Compare(k, from) > 0 {
			break
		}
		start = i
	}
	for i := start; i < count; i++ {
		_, child, err := branch(p, i)
		if err != nil {
			return false, err
		}
		cp, err := b.db.page(child)
		if err != nil {
			return false, err
		}
		if more, err := b.walkPage(cp, from, depth+1, budget, fn); !more || err != nil {
			return false, err
		}
	}
	return true, nil
}

// find returns the leaf element of key, if any.
func (b *Bucket) find(key []byte) (flags uint32, v []byte, found bool, err error) {
	err = b.walk(key, func(f uint32, k, val []byte) (bool, error) {
		if bytes.Equal(k, key) {
			flags, v, found = f, val, true
		}
		return false, nil
	})
	return flags, v, found, err
}

// Get returns the value of key, or nil when it is absent or a bucket.
func (b *Bucket) Get(key []byte) ([]byte, error) {
	flags, v, found, err := b.find(key)
	if err != nil || !found || flags&bucketLeaf != 0 {
		return nil, err
	}
	return v, nil
}

// Bucket returns the nested bucket name, or nil when there is none.
func (b *Bucket) Bucket(name []byte) (*Bucket, error) {
	flags, v, found, err := b.find(name)
	if err != nil || !found || flags&bucketLeaf == 0 {
		return nil, err
	}
	return b.child(v)
}

func (b *Bucket) child(v []byte) (*Bucket, error) {
	if len(v) < bucketHeader {
		return nil, ErrCorrupt
	}
	c := &Bucket{db: b.db, root: le.Uint64(v)}
	if c.root == 0 {
		c.inline = v[bucketHeader:]
	}
	return c, nil
}

// ForEach visits every key in order; v is nil for a nested bucket, as in
// bbolt. k and v are valid only during the call.
func (b *Bucket) ForEach(fn func(k, v []byte) error) error {
	return b.walk(nil, func(flags uint32, k, v []byte) (bool, error) {
		if flags&bucketLeaf != 0 {
			v = nil
		}
		if err := fn(k, v); err != nil {
			return false, err
		}
		return true, nil
	})
}
