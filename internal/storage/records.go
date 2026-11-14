package storage

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

// records holds the record rows of live zones: in the zone buckets of the
// bbolt file, or in a zonelog store beside it (Options.Engine). Every other
// byte (authority, fences, sequences, history, receipts, staging, counters)
// stays in bbolt. Each call runs inside the bbolt transaction it is given;
// rows written in an update become visible with that transaction's commit.
type records interface {
	// zone visits the rows of one zone in id order, behind the id after
	// ("" from the first). Without payloads a row has its size, not its bytes.
	zone(tx *bolt.Tx, z protocol.ZoneKey, after string, payloads bool, visit func(*row) (bool, error)) error
	// walk visits the zones inside query (nil: every zone) from the zone
	// from on (its rows behind the id after), in the engine's key order,
	// with visit(z, nil) before the rows of each zone. A visit may return
	// errSkipZone (itself, not wrapped) to pass the rest of the zone's rows.
	walk(tx *bolt.Tx, query *protocol.ZoneKey, from *protocol.ZoneKey, after string, payloads bool, visit func(protocol.ZoneKey, *row) (bool, error)) error
	get(tx *bolt.Tx, z protocol.ZoneKey, id string) (*row, error)
	put(tx *bolt.Tx, z protocol.ZoneKey, r Record, raw []byte) error
	// clear removes every row of a zone; drop removes the zone itself.
	clear(tx *bolt.Tx, z protocol.ZoneKey) error
	drop(tx *bolt.Tx, z protocol.ZoneKey) error
	// size is what a record's row takes against capacity, without its key;
	// raw is its JSON. bytes is what all the rows take, keys included.
	size(r Record, raw []byte) (int, error)
	bytes(tx *bolt.Tx) (int64, error)
	// done ends an update and returns its outcome: with err nil it makes the
	// buffered rows durable before bbolt commits; otherwise it forgets them
	// and returns err.
	done(tx *bolt.Tx, err error) error
	close() error
}

var errSkipZone = errors.New("skip zone")

// row is one stored record: its canonical JSON (bbolt), or the record
// itself (zonelog). size is what the row takes against capacity (records.size),
// whether or not the payload was read.
type row struct {
	id     string
	raw    []byte
	record *Record
	size   int
}

func (r *row) decode() (Record, error) {
	if r.record != nil {
		return *r.record, nil
	}
	var out Record
	err := json.Unmarshal(r.raw, &out)
	return out, err
}

func (r *row) json() ([]byte, error) {
	if r.raw != nil {
		return r.raw, nil
	}
	return json.Marshal(r.record)
}

func (r *row) metrics() (RecordMetrics, error) {
	if r.record != nil {
		return RecordMetrics{ID: r.id, Metrics: r.record.Metrics, Deleted: r.record.Deleted, Weight: r.record.Weight}, nil
	}
	var out RecordMetrics
	err := unmarshalRecordMetrics(r.raw, &out)
	return out, err
}

// rowsOf reads one zone's rows into a slice.
func rowsOf(s records, tx *bolt.Tx, z protocol.ZoneKey, payloads bool) ([]*row, error) {
	var out []*row
	err := s.zone(tx, z, "", payloads, func(r *row) (bool, error) {
		out = append(out, r)
		return true, nil
	})
	return out, err
}

// hasZones reports whether any zone holds rows (bbolt: any zone bucket).
func hasZones(s records, tx *bolt.Tx) (bool, error) {
	found := false
	err := s.walk(tx, nil, nil, "", false, func(protocol.ZoneKey, *row) (bool, error) {
		found = true
		return false, nil
	})
	return found, err
}

// boltRows keeps rows under prefix 1 of each zone bucket of the live bucket.
type boltRows struct{}

func (boltRows) zone(tx *bolt.Tx, z protocol.ZoneKey, after string, _ bool, visit func(*row) (bool, error)) error {
	return boltZoneRows(tx.Bucket(liveBucket).Bucket(zoneBytes(z)), after, visit)
}

func boltZoneRows(b *bolt.Bucket, after string, visit func(*row) (bool, error)) error {
	if b == nil {
		return nil
	}
	c := zoneRecords(b).Cursor()
	k, v := c.First()
	if after != "" {
		k, v = c.Seek([]byte(after))
		if bytes.Equal(k, []byte(after)) {
			k, v = c.Next()
		}
	}
	for ; k != nil; k, v = c.Next() {
		if v == nil {
			return fmt.Errorf("invalid record bucket")
		}
		if more, err := visit(&row{id: string(k), raw: v, size: len(v)}); !more || err != nil {
			return err
		}
	}
	return nil
}

func (boltRows) walk(tx *bolt.Tx, query *protocol.ZoneKey, from *protocol.ZoneKey, after string, _ bool, visit func(protocol.ZoneKey, *row) (bool, error)) error {
	live := tx.Bucket(liveBucket)
	cursor := live.Cursor()
	var prefix []byte
	if query != nil {
		prefix = []byte(query.Collection + "\x00")
		if query.Location != "@" {
			prefix = append(prefix, query.Location...)
		}
	}
	key, value := cursor.Seek(prefix)
	if from != nil {
		key, value = cursor.Seek(zoneBytes(*from))
	}
	for ; key != nil && bytes.HasPrefix(key, prefix); key, value = cursor.Next() {
		if value != nil {
			return fmt.Errorf("invalid live zone bucket")
		}
		z, err := decodeZoneKey(key)
		if err != nil {
			return err
		}
		if !containsInventoryQuery(query, z) {
			continue
		}
		more, err := visit(z, nil)
		if err == errSkipZone {
			continue
		}
		if !more || err != nil {
			return err
		}
		stop, behind := false, ""
		if from != nil && z == *from {
			behind = after
		}
		err = boltZoneRows(live.Bucket(key), behind, func(r *row) (bool, error) {
			more, err := visit(z, r)
			stop = !more
			return more, err
		})
		if err == errSkipZone {
			continue
		}
		if stop || err != nil {
			return err
		}
	}
	return nil
}

func (boltRows) get(tx *bolt.Tx, z protocol.ZoneKey, id string) (*row, error) {
	b := tx.Bucket(liveBucket).Bucket(zoneBytes(z))
	if b == nil {
		return nil, nil
	}
	if raw := zoneRecords(b).Get([]byte(id)); raw != nil {
		return &row{id: id, raw: raw, size: len(raw)}, nil
	}
	return nil, nil
}

func (boltRows) put(tx *bolt.Tx, z protocol.ZoneKey, r Record, raw []byte) error {
	b, err := zoneBucket(tx.Bucket(liveBucket), z)
	if err != nil {
		return err
	}
	return zoneRecords(b).Put([]byte(r.ID), raw)
}

func (boltRows) clear(tx *bolt.Tx, z protocol.ZoneKey) error {
	if b := tx.Bucket(liveBucket).Bucket(zoneBytes(z)); b != nil {
		return clearZoneRecords(b)
	}
	return nil
}

func (boltRows) drop(tx *bolt.Tx, z protocol.ZoneKey) error {
	live := tx.Bucket(liveBucket)
	if live.Bucket(zoneBytes(z)) == nil {
		return nil
	}
	return live.DeleteBucket(zoneBytes(z))
}

func (boltRows) size(_ Record, raw []byte) (int, error) { return len(raw), nil }

// bytes is zero: bbolt counts the rows with the rest of the live bucket.
func (boltRows) bytes(*bolt.Tx) (int64, error) { return 0, nil }

func (boltRows) done(_ *bolt.Tx, err error) error { return err }

func (boltRows) close() error { return nil }
