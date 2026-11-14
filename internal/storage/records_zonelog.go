package storage

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"slices"

	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/zonelog"
)

// rowBytesKey counts what the rows in zonelog take against capacity, in the
// same units as bbolt's live bucket: key 1+len(id), value the JSON record.
var rowBytesKey = []byte("zonelog-row-bytes")

// zonelogRows keeps the rows of live zones in a zonelog store. An update
// buffers its puts and clears and applies them in done, before bbolt
// commits. A crash in between leaves rows bbolt does not know of: a write
// that was never acknowledged (its retry finds equal bytes and is applied in
// bbolt), or the rows of an install or a collect that is run again. The
// reverse, bbolt ahead of zonelog, cannot happen.
//
// A tombstone, and a record with more metrics than zonelog keeps in
// columns, is an opaque row whose payload is the record's JSON. Every read
// loads it. A tombstone is also uncounted: zonelog's zone sums count live
// records only. A wide record counts, without its metrics.
type zonelogRows struct {
	db      *zonelog.Store
	pending map[string]*pendingZone
	delta   int64
}

type pendingZone struct {
	zone protocol.ZoneKey
	rows map[string]*Record // nil: removed in this update
}

func openZonelogRows(dir string, noSync bool) (*zonelogRows, error) {
	db, err := zonelog.Open(dir, zonelog.Options{NoSync: noSync})
	if err != nil {
		return nil, err
	}
	return &zonelogRows{db: db, pending: map[string]*pendingZone{}}, nil
}

func toLog(r Record) (zonelog.Record, error) {
	out := zonelog.Record{Collection: r.Collection, Location: r.Location, ID: r.ID}
	var err error
	if r.Deleted {
		// The record's JSON is its payload: a tombstone, kept for snapshots
		// and seals and out of the sums.
		out.Opaque, out.Uncounted, out.Weight = true, r.Deleted, r.Weight
		out.Payload, err = json.Marshal(r)
		return out, err
	}
	out.Metrics, out.Weight = r.Metrics, r.Weight
	if r.Binary {
		out.Binary = true
		err = json.Unmarshal(r.Payload, &out.Payload)
		return out, err
	}
	if len(r.Payload) > 0 {
		// The bytes json.Marshal stores in bbolt: compact, HTML escaped.
		out.Payload, err = json.Marshal(r.Payload)
	}
	return out, err
}

func fromLog(z zonelog.Record) (Record, error) {
	if z.Opaque {
		var r Record
		err := json.Unmarshal(z.Payload, &r)
		return r, err
	}
	// A memtable row hands out its own slices: copy them.
	r := Record{Collection: z.Collection, Location: z.Location, ID: z.ID, Metrics: slices.Clone(z.Metrics)}
	if z.Weight != 1 {
		r.Weight = z.Weight
	}
	if z.Binary {
		raw, err := json.Marshal(z.Payload)
		r.Binary, r.Payload = true, raw
		return r, err
	}
	if len(z.Payload) > 0 {
		r.Payload = json.RawMessage(bytes.Clone(z.Payload))
	}
	return r, nil
}

// MaxMetrics is the most metrics a record has: a write or a batch with more
// is refused, never stored without them. A zonelog page is as wide as its
// widest row (256 rows of 128 f64 columns: 256 KiB).
const MaxMetrics = 128

// logSize is what a row takes in zonelog, as capacity counts it: a header,
// its metrics and its payload (the record's JSON when weight is -1). It is
// not the JSON length bbolt counts: on this engine the JSON is not stored.
func logSize(metrics, payload int) int { return 16 + 8*metrics + payload }

func (z *zonelogRows) size(r Record, _ []byte) (int, error) {
	rec, err := toLog(r)
	return logSize(len(rec.Metrics), len(rec.Payload)), err
}

// logRow makes a row of a zonelog record whose payload has payloadBytes
// bytes, read or not.
func logRow(z zonelog.Record, payloadBytes int) (*row, error) {
	r, err := fromLog(z)
	if err != nil {
		return nil, err
	}
	return &row{id: r.ID, record: &r, size: logSize(len(z.Metrics), payloadBytes)}, nil
}

func (z *zonelogRows) zone(tx *Tx, zone protocol.ZoneKey, after string, payloads bool, visit func(*row) (bool, error)) error {
	var ids []string
	p := z.pending[string(zoneBytes(zone))]
	if p != nil {
		for id := range p.rows {
			if id > after {
				ids = append(ids, id)
			}
		}
		slices.Sort(ids)
	}
	stop := false
	// emit visits the pending rows before id ("": all that are left).
	emit := func(before string) error {
		for len(ids) > 0 && !stop && (before == "" || ids[0] < before) {
			id := ids[0]
			ids = ids[1:]
			if r := p.rows[id]; r != nil {
				size, err := z.size(*r, nil)
				if err != nil {
					return err
				}
				more, err := visit(&row{id: id, record: r, size: size})
				if stop = !more; err != nil {
					return err
				}
			}
		}
		return nil
	}
	var failed error
	err := z.scan(zone.Collection, zone.Location, after, payloads, func(rec zonelog.Record, size int) bool {
		if rec.Location != zone.Location {
			return false
		}
		if failed = emit(rec.ID); failed != nil || stop {
			return false
		}
		if p != nil {
			if _, ok := p.rows[rec.ID]; ok {
				return true // emitted, or removed, from pending
			}
		}
		r, err := logRow(rec, size)
		if err != nil {
			failed = err
			return false
		}
		more, err := visit(r)
		failed, stop = err, !more
		return more && err == nil
	})
	if err = errors.Join(err, failed); err != nil || stop {
		return err
	}
	return emit("")
}

func (z *zonelogRows) scan(collection, location, after string, payloads bool, visit func(zonelog.Record, int) bool) error {
	var from *zonelog.Record
	if after != "" {
		from = &zonelog.Record{Location: location, ID: after}
	}
	return scanPaged(z.db, collection, location, from, loader(payloads), visit)
}

// loader reads a payload when asked to, and always for a row whose payload
// is the record.
func loader(payloads bool) func(zonelog.Record) bool {
	return func(r zonelog.Record) bool { return payloads || r.Opaque }
}

var errWalkPending = errors.New("storage: a walk over zones in an update that wrote rows")

func (z *zonelogRows) walk(tx *Tx, query *protocol.ZoneKey, from *protocol.ZoneKey, after string, payloads bool, visit func(protocol.ZoneKey, *row) (bool, error)) error {
	if len(z.pending) > 0 {
		return errWalkPending
	}
	for _, collection := range z.db.Collections() {
		if query != nil && collection != query.Collection || from != nil && collection < from.Collection {
			continue
		}
		root := "@"
		if query != nil {
			root = query.Location
		}
		var current protocol.ZoneKey
		started, skip, stop := false, false, false
		var start *zonelog.Record
		// A walk from a zone visits that zone first, even with no row left
		// behind after: a paged read checks where it resumes.
		if from != nil && collection == from.Collection {
			start = &zonelog.Record{Location: from.Location, ID: after}
			current, started = *from, true
			more, err := visit(current, nil)
			if skip = err == errSkipZone; !skip && (!more || err != nil) {
				return err
			}
		}
		var failed error
		next := func(rec zonelog.Record, size int) bool {
			if !started || rec.Location != current.Location {
				zone, err := protocol.NewZoneKey(collection, rec.Location)
				if err != nil {
					failed = err
					return false
				}
				current, started = zone, true
				more, err := visit(current, nil)
				if skip = err == errSkipZone; !skip && (!more || err != nil) {
					failed, stop = err, true
					return false
				}
			}
			if skip {
				return true
			}
			r, err := logRow(rec, size)
			if err == nil {
				var more bool
				more, err = visit(current, r)
				if err == errSkipZone {
					skip = true
					return true
				}
				stop = !more
			}
			failed = err
			return !stop && err == nil
		}
		err := scanPaged(z.db, collection, root, start, loader(payloads), next)
		if err = errors.Join(err, failed); err != nil || stop {
			return err
		}
	}
	return nil
}

func (z *zonelogRows) get(tx *Tx, zone protocol.ZoneKey, id string) (*row, error) {
	if p := z.pending[string(zoneBytes(zone))]; p != nil {
		if r, ok := p.rows[id]; ok {
			if r == nil {
				return nil, nil
			}
			size, err := z.size(*r, nil)
			return &row{id: id, record: r, size: size}, err
		}
	}
	rec, ok, err := z.db.Get(zone.Collection, zone.Location, id)
	if err != nil || !ok {
		return nil, err
	}
	return logRow(rec, len(rec.Payload))
}

func (z *zonelogRows) set(zone protocol.ZoneKey, id string, r *Record) {
	key := string(zoneBytes(zone))
	p := z.pending[key]
	if p == nil {
		p = &pendingZone{zone: zone, rows: map[string]*Record{}}
		z.pending[key] = p
	}
	p.rows[id] = r
}

func (z *zonelogRows) put(tx *Tx, zone protocol.ZoneKey, r Record, raw []byte) error {
	old, err := z.get(tx, zone, r.ID)
	if err != nil {
		return err
	}
	size, err := z.size(r, raw)
	if err != nil {
		return err
	}
	before := -1
	if old != nil {
		before = old.size
	}
	z.delta += rowDelta(len(r.ID), before, size)
	z.set(zone, r.ID, &r)
	return nil
}

func (z *zonelogRows) clear(tx *Tx, zone protocol.ZoneKey) error {
	var gone []*row
	if err := z.zone(tx, zone, "", false, func(r *row) (bool, error) {
		gone = append(gone, r)
		return true, nil
	}); err != nil {
		return err
	}
	for _, r := range gone {
		z.delta -= int64(1 + len(r.id) + r.size)
		z.set(zone, r.id, nil)
	}
	return nil
}

func (z *zonelogRows) drop(tx *Tx, zone protocol.ZoneKey) error {
	if err := z.clear(tx, zone); err != nil {
		return err
	}
	if live := tx.Bucket(liveBucket); live.Bucket(zoneBytes(zone)) != nil {
		return live.DeleteBucket(zoneBytes(zone))
	}
	return nil
}

func (z *zonelogRows) bytes(tx *Tx) (int64, error) {
	return storedRowBytes(tx) + z.delta, nil
}

func storedRowBytes(tx *Tx) int64 {
	if raw := tx.Bucket(metaBucket).Get(rowBytesKey); len(raw) == 8 {
		return int64(binary.BigEndian.Uint64(raw))
	}
	return 0
}

// done ends an update: with err nil it commits the record rows and the
// control rows it wrote as one zonelog batch; otherwise it forgets them.
func (z *zonelogRows) done(tx *Tx, err error) error {
	pending, delta := z.pending, z.delta
	z.pending, z.delta = map[string]*pendingZone{}, 0
	if err != nil {
		return err
	}
	if delta != 0 {
		if err := tx.Bucket(metaBucket).Put(rowBytesKey, number(uint64(storedRowBytes(tx)+delta))); err != nil {
			return err
		}
	}
	keys := make([]string, 0, len(pending))
	for key := range pending {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	var batch []zonelog.Mutation
	for _, key := range keys {
		p := pending[key]
		ids := make([]string, 0, len(p.rows))
		for id := range p.rows {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		for _, id := range ids {
			m := zonelog.Mutation{Record: zonelog.Record{Collection: p.zone.Collection, Location: p.zone.Location, ID: id, Deleted: true}}
			if r := p.rows[id]; r != nil {
				if m.Record, err = toLog(*r); err != nil {
					return err
				}
			}
			batch = append(batch, m)
		}
	}
	if batch = append(batch, tx.mutations()...); len(batch) == 0 {
		return nil
	}
	_, err = z.db.Apply(batch, nil)
	return err
}

func (z *zonelogRows) close() error { return z.db.Close() }

// scanPage is how many records scanPaged reads under zonelog's lock.
const scanPage = 512

// scanPaged is ScanWith with visit called outside zonelog's read lock, a
// page of records at a time: a visit may read the store again (control
// rows), and a read lock taken twice deadlocks once a writer waits between
// the two. Callers hold rowsMu, so no update lands between pages.
func scanPaged(db *zonelog.Store, collection, location string, after *zonelog.Record, load func(zonelog.Record) bool, visit func(zonelog.Record, int) bool) error {
	type item struct {
		r    zonelog.Record
		size int
	}
	page := make([]item, 0, scanPage)
	for {
		page = page[:0]
		err := db.ScanWith(collection, location, after, load, func(r zonelog.Record, size int) bool {
			page = append(page, item{r, size})
			return len(page) < scanPage
		})
		if err != nil {
			return err
		}
		for _, it := range page {
			if !visit(it.r, it.size) {
				return nil
			}
		}
		if len(page) < scanPage {
			return nil
		}
		last := page[len(page)-1].r
		after = &zonelog.Record{Location: last.Location, ID: last.ID}
	}
}
