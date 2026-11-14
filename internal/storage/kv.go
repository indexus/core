package storage

import (
	"errors"
	"slices"
	"strings"

	"github.com/indexus/go-indexus-core/internal/zonelog"
)

// The control state of a store (meta, authority, fences, zone sequences,
// receipts, history, staging, counters) is rows of the zonelog collection
// kvCollection, in the nested buckets bbolt gave it before. A transaction
// reads the committed rows under its own writes; an update commits its
// writes and the record rows of the same update as one zonelog batch: one
// frame, one fsync, all or nothing.
//
// A row's id is its path: each bucket name and then the key, each escaped
// (0x00 as 00 01) and ended by 00 00, so ids sort as bbolt sorts a bucket's
// keys and a bucket's rows follow its own row. The payload is 'b' for a
// bucket or 'v' and the value.
const kvCollection = "\x00kv"

var (
	errKVReadOnly     = errors.New("storage: write in a read transaction")
	errKVBucketExists = errors.New("storage: bucket exists")
	errKVNoBucket     = errors.New("storage: no such bucket")
	errKVIncompatible = errors.New("storage: a key and a bucket of the same name")
)

// Tx is one read or update of the control state.
type Tx struct {
	db       *zonelog.Store
	writable bool
	version  uint64
	pending  map[string][]byte // path → payload; nil: deleted
}

func newTx(db *zonelog.Store, writable bool) *Tx {
	return &Tx{db: db, writable: writable, version: db.Seq(), pending: map[string][]byte{}}
}

// ID changes with every commit that changed anything (zonelog's seq).
func (tx *Tx) ID() int { return int(tx.version) }

func (tx *Tx) root() *Bucket { return &Bucket{tx: tx} }

func (tx *Tx) Bucket(name []byte) *Bucket { return tx.root().Bucket(name) }
func (tx *Tx) CreateBucket(name []byte) (*Bucket, error) {
	return tx.root().CreateBucket(name)
}
func (tx *Tx) CreateBucketIfNotExists(name []byte) (*Bucket, error) {
	return tx.root().CreateBucketIfNotExists(name)
}
func (tx *Tx) DeleteBucket(name []byte) error { return tx.root().DeleteBucket(name) }
func (tx *Tx) ForEach(fn func(name []byte, b *Bucket) error) error {
	root := tx.root()
	return root.ForEach(func(k, v []byte) error {
		if v != nil {
			return nil
		}
		return fn(k, root.Bucket(k))
	})
}

// mutations are the rows the update wrote, for its batch.
func (tx *Tx) mutations() []zonelog.Mutation {
	keys := make([]string, 0, len(tx.pending))
	for k := range tx.pending {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]zonelog.Mutation, len(keys))
	for i, k := range keys {
		// Counted rows: control rows are live data, and zonelog takes rows
		// that are neither live nor counted for waste to merge away.
		r := zonelog.Record{Collection: kvCollection, Location: "@", ID: k, Payload: tx.pending[k]}
		r.Deleted = r.Payload == nil
		out[i].Record = r
	}
	return out
}

// get is the payload at path: the update's own write, else the committed row.
func (tx *Tx) get(path string) ([]byte, error) {
	if p, ok := tx.pending[path]; ok {
		return p, nil
	}
	r, ok, err := tx.db.Get(kvCollection, "@", path)
	if err != nil || !ok {
		return nil, err
	}
	return r.Payload, nil
}

func (tx *Tx) set(path string, payload []byte) error {
	if !tx.writable {
		return errKVReadOnly
	}
	tx.pending[path] = payload
	return nil
}

// children calls visit with the direct children of the bucket at prefix
// whose paths are not below from (from starts with prefix), in order: the
// committed rows under the update's own writes.
func (tx *Tx) children(prefix, from string, visit func(path string, payload []byte) bool) error {
	from = max(from, prefix)
	var mine []string
	for k := range tx.pending {
		if k >= from && strings.HasPrefix(k, prefix) && direct(k[len(prefix):]) {
			mine = append(mine, k)
		}
	}
	slices.Sort(mine)
	stop := false
	emit := func(before string) { // the update's rows before before ("": all)
		for len(mine) > 0 && !stop && (before == "" || mine[0] < before) {
			if p := tx.pending[mine[0]]; p != nil {
				stop = !visit(mine[0], p)
			}
			mine = mine[1:]
		}
	}
	var after *zonelog.Record
	if from != "" {
		after = &zonelog.Record{Location: "@", ID: from[:len(from)-1]}
	}
	err := scanPaged(tx.db, kvCollection, "@", after, func(zonelog.Record) bool { return true }, func(r zonelog.Record, _ int) bool {
		switch {
		case r.ID < from:
			return true
		case !strings.HasPrefix(r.ID, prefix):
			return false
		case !direct(r.ID[len(prefix):]):
			return true // below a child bucket
		}
		if emit(r.ID); stop {
			return false
		}
		if _, ok := tx.pending[r.ID]; ok {
			return true // the update's version, emitted in order
		}
		stop = !visit(r.ID, r.Payload)
		return !stop
	})
	emit("")
	return err
}

// direct reports whether rest, a path below a bucket, is one element.
func direct(rest string) bool {
	i := strings.Index(rest, "\x00\x00")
	return i >= 0 && i == len(rest)-2
}

func escape(name []byte) string {
	return strings.ReplaceAll(string(name), "\x00", "\x00\x01")
}

func element(name []byte) string { return escape(name) + "\x00\x00" }

func unescape(elem string) []byte {
	return []byte(strings.ReplaceAll(strings.TrimSuffix(elem, "\x00\x00"), "\x00\x01", "\x00"))
}

// Bucket is a bucket of a transaction; the root bucket has prefix "".
type Bucket struct {
	tx     *Tx
	prefix string
}

func (b *Bucket) Bucket(name []byte) *Bucket {
	path := b.prefix + element(name)
	if p, err := b.tx.get(path); err != nil || len(p) == 0 || p[0] != 'b' {
		return nil
	}
	return &Bucket{b.tx, path}
}

func (b *Bucket) CreateBucket(name []byte) (*Bucket, error) {
	path := b.prefix + element(name)
	p, err := b.tx.get(path)
	if err != nil {
		return nil, err
	}
	if p != nil {
		return nil, errKVBucketExists
	}
	return &Bucket{b.tx, path}, b.tx.set(path, []byte{'b'})
}

func (b *Bucket) CreateBucketIfNotExists(name []byte) (*Bucket, error) {
	if c := b.Bucket(name); c != nil {
		return c, nil
	}
	return b.CreateBucket(name)
}

// DeleteBucket removes a bucket and everything below it.
func (b *Bucket) DeleteBucket(name []byte) error {
	c := b.Bucket(name)
	if c == nil {
		return errKVNoBucket
	}
	var below []string
	err := c.walk(func(path string) { below = append(below, path) })
	for _, path := range below {
		if err == nil {
			err = b.tx.set(path, nil)
		}
	}
	if err != nil {
		return err
	}
	return b.tx.set(c.prefix, nil)
}

// walk calls fn with every path below b, at any depth.
func (b *Bucket) walk(fn func(path string)) error {
	return b.tx.children(b.prefix, "", func(path string, payload []byte) bool {
		fn(path)
		if payload[0] == 'b' {
			(&Bucket{b.tx, path}).walk(fn)
		}
		return true
	})
}

// Get returns a key's value, nil for none or for a bucket. The bytes are
// the transaction's: copy them to keep them.
func (b *Bucket) Get(key []byte) []byte {
	p, err := b.tx.get(b.prefix + element(key))
	if err != nil || len(p) == 0 || p[0] != 'v' {
		return nil
	}
	return p[1:]
}

func (b *Bucket) Put(key, value []byte) error {
	path := b.prefix + element(key)
	if p, err := b.tx.get(path); err != nil {
		return err
	} else if len(p) > 0 && p[0] == 'b' {
		return errKVIncompatible
	}
	return b.tx.set(path, append([]byte{'v'}, value...))
}

func (b *Bucket) Delete(key []byte) error {
	path := b.prefix + element(key)
	if p, err := b.tx.get(path); err != nil || p == nil {
		return err
	} else if p[0] == 'b' {
		return errKVIncompatible
	}
	return b.tx.set(path, nil)
}

// ForEach calls fn with each key and value of b in order; a bucket has a nil
// value.
func (b *Bucket) ForEach(fn func(k, v []byte) error) error {
	var failed error
	err := b.tx.children(b.prefix, "", func(path string, payload []byte) bool {
		var v []byte
		if payload[0] == 'v' {
			v = payload[1:]
		}
		failed = fn(unescape(path[len(b.prefix):]), v)
		return failed == nil
	})
	return errors.Join(err, failed)
}

// BucketStats counts a bucket's direct children: BucketN is 1 (itself) plus
// its sub-buckets, KeyN its keys.
type BucketStats struct{ BucketN, KeyN int }

func (b *Bucket) Stats() BucketStats {
	st := BucketStats{BucketN: 1}
	b.tx.children(b.prefix, "", func(_ string, payload []byte) bool {
		if payload[0] == 'b' {
			st.BucketN++
		} else {
			st.KeyN++
		}
		return true
	})
	return st
}

func (b *Bucket) Cursor() *Cursor { return &Cursor{b: b} }

// Cursor walks one bucket's keys in order; at the end a key is nil.
type Cursor struct {
	b   *Bucket
	cur string
}

func (c *Cursor) First() ([]byte, []byte) { return c.from(c.b.prefix) }

func (c *Cursor) Seek(key []byte) ([]byte, []byte) {
	return c.from(c.b.prefix + escape(key))
}

func (c *Cursor) Next() ([]byte, []byte) {
	if c.cur == "" {
		return nil, nil
	}
	return c.from(c.cur + "\x00")
}

// Delete removes the key the cursor is at.
func (c *Cursor) Delete() error {
	if c.cur == "" {
		return nil
	}
	return c.b.Delete(unescape(c.cur[len(c.b.prefix):]))
}

func (c *Cursor) from(at string) ([]byte, []byte) {
	var k, v []byte
	c.cur = ""
	c.b.tx.children(c.b.prefix, at, func(path string, payload []byte) bool {
		c.cur, k = path, unescape(path[len(c.b.prefix):])
		if payload[0] == 'v' {
			v = payload[1:]
		}
		return false
	})
	if c.cur == "" {
		return nil, nil
	}
	return k, v
}
