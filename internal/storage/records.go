package storage

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

// Record rows live in a zonelog store beside the bbolt file (zonelogRows).
// Every other byte (authority, fences, sequences, history, receipts,
// staging, counters) stays in bbolt. Each call takes the bbolt transaction
// it runs in; rows written in an update become visible with its commit.

var errSkipZone = errors.New("skip zone")

// row is one stored record: the record itself, or its canonical JSON when
// read from a staging bucket. size is what the row takes against capacity,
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

// rowsOf reads one zone's rows into a slice.
func rowsOf(s *zonelogRows, tx *bolt.Tx, z protocol.ZoneKey, payloads bool) ([]*row, error) {
	var out []*row
	err := s.zone(tx, z, "", payloads, func(r *row) (bool, error) {
		out = append(out, r)
		return true, nil
	})
	return out, err
}

// hasZones reports whether any zone holds rows.
func hasZones(s *zonelogRows, tx *bolt.Tx) (bool, error) {
	found := false
	err := s.walk(tx, nil, nil, "", false, func(protocol.ZoneKey, *row) (bool, error) {
		found = true
		return false, nil
	})
	return found, err
}

// boltZoneRows visits the rows of a zone bucket: a staged zone.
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
