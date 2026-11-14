// bolt_reader.go reads a bbolt (go.etcd.io/bbolt, format version 2) file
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
//
// Not wired yet: export_bolt.go (branch refactor/storage-lean) swaps
// bolt.Open/View for openBolt, then bbolt leaves with migrateBolt.

package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/fnv"
	"io"
	"os"
)

const (
	boltMagic        = 0xED0CDAED
	boltVersion      = 2
	boltHeaderSize   = 16
	boltElementSize  = 16
	boltBucketHeader = 16
	boltBranchFlag   = 0x01
	boltLeafFlag     = 0x02
	boltBucketLeaf   = 0x01
	boltMaxDepth     = 64
)

// ErrCorrupt reports a file that is not a readable bbolt file.
var errBoltCorrupt = errors.New("boltread: corrupt or unsupported bbolt file")

var boltLE = binary.LittleEndian

type boltDB struct {
	f        *os.File
	size     int64
	pageSize int64
	root     *boltBucket

	highWater uint64 // first page never allocated
}

// Bucket is a read-only view of one bucket (the root bucket holds the
// top-level buckets).
type boltBucket struct {
	db     *boltDB
	root   uint64
	inline []byte // the bucket's page when root is 0
}

func openBolt(path string) (*boltDB, error) {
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

func (db *boltDB) Close() error { return db.f.Close() }

// Bucket returns the top-level bucket name, or nil when there is none.
func (db *boltDB) Bucket(name []byte) (*boltBucket, error) { return db.root.Bucket(name) }

// ForEach visits the top-level buckets (v is always nil for them).
func (db *boltDB) ForEach(fn func(k, v []byte) error) error { return db.root.ForEach(fn) }

func open(f *os.File) (*boltDB, error) {
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	db := &boltDB{f: f, size: st.Size()}
	// Page 0 says the page size; when it is torn, find page 1 at the usual sizes.
	first := make([]byte, 4096)
	n, err := f.ReadAt(first, 0)
	if err != nil && err != io.EOF {
		return nil, err
	}
	m0, ok0 := parseBoltMeta(first[:n])
	var m1 boltMeta
	ok1 := false
	sizes := []int64{1024, 2048, 4096, 8192, 16384, 32768, 65536}
	if ok0 {
		sizes = []int64{m0.pageSize}
	}
	for _, size := range sizes {
		buf := make([]byte, boltHeaderSize+boltMetaSize)
		if n, _ := f.ReadAt(buf, size); n == len(buf) {
			if m1, ok1 = parseBoltMeta(buf); ok1 && m1.pageSize == size {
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
		return nil, errBoltCorrupt
	}
	db.pageSize, db.highWater = m.pageSize, m.pgid
	db.root = &boltBucket{db: db, root: m.root}
	return db, nil
}

type boltMeta struct {
	pageSize int64
	root     uint64
	pgid     uint64
	txid     uint64
}

// magic, version, pageSize, flags (4 x u32), root bucket (2 x u64),
// freelist, pgid, txid (u64), then the fnv64a checksum of all that.
const boltMetaSize = 16 + 16 + 24 + 8

func parseBoltMeta(page []byte) (boltMeta, bool) {
	if len(page) < boltHeaderSize+boltMetaSize {
		return boltMeta{}, false
	}
	b := page[boltHeaderSize : boltHeaderSize+boltMetaSize]
	h := fnv.New64a()
	h.Write(b[:boltMetaSize-8])
	if boltLE.Uint32(b) != boltMagic || boltLE.Uint32(b[4:]) != boltVersion || boltLE.Uint64(b[boltMetaSize-8:]) != h.Sum64() {
		return boltMeta{}, false
	}
	size := int64(boltLE.Uint32(b[8:]))
	if size < 512 || size > 1<<20 {
		return boltMeta{}, false
	}
	return boltMeta{pageSize: size, root: boltLE.Uint64(b[16:]), pgid: boltLE.Uint64(b[40:]), txid: boltLE.Uint64(b[48:])}, true
}

// page reads page id with its overflow pages.
func (db *boltDB) page(id uint64) ([]byte, error) {
	off := int64(id) * db.pageSize
	if id < 2 || off/db.pageSize != int64(id) || off+db.pageSize > db.size {
		return nil, errBoltCorrupt
	}
	p := make([]byte, db.pageSize)
	if _, err := db.f.ReadAt(p, off); err != nil {
		return nil, err
	}
	if boltLE.Uint64(p) != id {
		return nil, errBoltCorrupt
	}
	if overflow := int64(boltLE.Uint32(p[12:])); overflow > 0 {
		if overflow > (db.size-off)/db.pageSize-1 {
			return nil, errBoltCorrupt
		}
		p = append(p, make([]byte, overflow*db.pageSize)...)
		if _, err := db.f.ReadAt(p[db.pageSize:], off+db.pageSize); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// slice returns p[at:at+n], checked.
func boltSlice(p []byte, at, n uint64) ([]byte, error) {
	if at > uint64(len(p)) || n > uint64(len(p))-at {
		return nil, errBoltCorrupt
	}
	return p[at : at+n : at+n], nil
}

// node is one parsed page: its flags and element count, checked.
func boltNode(p []byte) (flags uint16, count int, err error) {
	if len(p) < boltHeaderSize {
		return 0, 0, errBoltCorrupt
	}
	flags, count = boltLE.Uint16(p[8:]), int(boltLE.Uint16(p[10:]))
	if (flags != boltBranchFlag && flags != boltLeafFlag) || boltHeaderSize+count*boltElementSize > len(p) {
		return 0, 0, errBoltCorrupt
	}
	return flags, count, nil
}

// branch returns the key and child of element i.
func boltBranch(p []byte, i int) ([]byte, uint64, error) {
	e := uint64(boltHeaderSize + i*boltElementSize)
	k, err := boltSlice(p, e+uint64(boltLE.Uint32(p[e:])), uint64(boltLE.Uint32(p[e+4:])))
	return k, boltLE.Uint64(p[e+8:]), err
}

// leaf returns the flags, key and value of element i.
func boltLeaf(p []byte, i int) (uint32, []byte, []byte, error) {
	e := uint64(boltHeaderSize + i*boltElementSize)
	at, ksize, vsize := e+uint64(boltLE.Uint32(p[e+4:])), uint64(boltLE.Uint32(p[e+8:])), uint64(boltLE.Uint32(p[e+12:]))
	k, err := boltSlice(p, at, ksize)
	if err != nil {
		return 0, nil, nil, err
	}
	v, err := boltSlice(p, at+ksize, vsize)
	return boltLE.Uint32(p[e:]), k, v, err
}

func (b *boltBucket) rootPage() ([]byte, error) {
	if b.root == 0 {
		return b.inline, nil
	}
	return b.db.page(b.root)
}

// walk visits the leaf elements in key order, from the first key >= from
// (all when from is nil); fn returns false to stop.
func (b *boltBucket) walk(from []byte, fn func(flags uint32, k, v []byte) (bool, error)) error {
	p, err := b.rootPage()
	if err != nil {
		return err
	}
	budget := b.db.size / b.db.pageSize // a page is read once per walk, or the file loops
	_, err = b.walkPage(p, from, 0, &budget, fn)
	return err
}

func (b *boltBucket) walkPage(p, from []byte, depth int, budget *int64, fn func(uint32, []byte, []byte) (bool, error)) (bool, error) {
	flags, count, err := boltNode(p)
	if err != nil || depth > boltMaxDepth || *budget < 0 {
		return false, errBoltCorrupt
	}
	*budget--
	if flags == boltLeafFlag {
		for i := 0; i < count; i++ {
			f, k, v, err := boltLeaf(p, i)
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
		return false, errBoltCorrupt // an inline bucket is a single leaf
	}
	start := 0
	for i := 1; from != nil && i < count; i++ { // last child whose first key <= from
		k, _, err := boltBranch(p, i)
		if err != nil {
			return false, err
		}
		if bytes.Compare(k, from) > 0 {
			break
		}
		start = i
	}
	for i := start; i < count; i++ {
		_, child, err := boltBranch(p, i)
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
func (b *boltBucket) find(key []byte) (flags uint32, v []byte, found bool, err error) {
	err = b.walk(key, func(f uint32, k, val []byte) (bool, error) {
		if bytes.Equal(k, key) {
			flags, v, found = f, val, true
		}
		return false, nil
	})
	return flags, v, found, err
}

// Get returns the value of key, or nil when it is absent or a bucket.
func (b *boltBucket) Get(key []byte) ([]byte, error) {
	flags, v, found, err := b.find(key)
	if err != nil || !found || flags&boltBucketLeaf != 0 {
		return nil, err
	}
	return v, nil
}

// Bucket returns the nested bucket name, or nil when there is none.
func (b *boltBucket) Bucket(name []byte) (*boltBucket, error) {
	flags, v, found, err := b.find(name)
	if err != nil || !found || flags&boltBucketLeaf == 0 {
		return nil, err
	}
	return b.child(v)
}

func (b *boltBucket) child(v []byte) (*boltBucket, error) {
	if len(v) < boltBucketHeader {
		return nil, errBoltCorrupt
	}
	c := &boltBucket{db: b.db, root: boltLE.Uint64(v)}
	if c.root == 0 {
		c.inline = v[boltBucketHeader:]
	}
	return c, nil
}

// ForEach visits every key in order; v is nil for a nested bucket, as in
// bbolt. k and v are valid only during the call.
func (b *boltBucket) ForEach(fn func(k, v []byte) error) error {
	return b.walk(nil, func(flags uint32, k, v []byte) (bool, error) {
		if flags&boltBucketLeaf != 0 {
			v = nil
		}
		if err := fn(k, v); err != nil {
			return false, err
		}
		return true, nil
	})
}
