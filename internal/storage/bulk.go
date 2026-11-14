package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/indexus/go-indexus-core/internal/bulk"
	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/zonelog"
	bolt "go.etcd.io/bbolt"
)

var (
	ErrBulkEngine = errors.New("bulk ingest needs storage engine zonelog")
	// ErrBulkOverlap: the zone already holds records and the batch does not
	// replace them.
	ErrBulkOverlap = fmt.Errorf("%w: the zone holds records; ingest with replace", ErrConflict)
	// ErrBulkInvalid: the batch is not what its manifest says, or not a batch.
	ErrBulkInvalid = errors.New("invalid batch")
)

// bulkBucket keeps, under meta, the receipt of every installed batch.
var bulkBucket = []byte("bulk-v1")

// BulkReceipt is what a node keeps of a batch: one per batch, not per record.
type BulkReceipt struct {
	Batch      string
	Collection string
	Zone       string
	Replace    bool
	Records    int64
	Replaced   int64 // old records the batch replaced or deleted
	Bytes      int64 // what its rows take against capacity
	At         time.Time
}

type BulkResult struct {
	BulkReceipt
	Zones   int64
	Already bool // the same batch was installed before: nothing changed
}

// IngestBulk installs a staged batch of one collection at or below one zone
// in one cut. It reads and checks the whole batch first: key order, the
// zone, the checksums and sums of its manifest, and the writable authority
// of this disk for every zone a record is in, under the write lock, so no
// write, fence or handoff commits meanwhile. Without replace the zone must
// hold no record; with replace the batch is the zone's new content. The
// rows go into one zonelog segment; nothing is visible before the manifest
// rename, and the receipt is a row of the same cut. The batch gets no
// history, no per-record receipt and no sequence: a later write to one of
// its records starts the history of that zone. The same batch again is a
// no-op.
func (s *Store) IngestBulk(ctx context.Context, r *bulk.Reader, replace bool) (BulkResult, error) {
	rows, ok := s.rows.(*zonelogRows)
	if !ok {
		return BulkResult{}, ErrBulkEngine
	}
	m := r.Manifest()
	if _, err := protocol.NewZoneKey(m.Collection, m.Zone); err != nil {
		return BulkResult{}, fmt.Errorf("%w: %v", ErrBulkInvalid, err)
	}
	result := BulkResult{BulkReceipt: BulkReceipt{Batch: m.ID(), Collection: m.Collection, Zone: m.Zone, Replace: replace, Records: m.Records}}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	var control *causalSnapshot
	var usage protocol.ResourceCounters
	err := s.db.View(func(tx *bolt.Tx) error {
		if raw := bulkReceipt(tx, result.Batch); raw != nil {
			result.Already = true
			return json.Unmarshal(raw, &result.BulkReceipt)
		}
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		// A handoff or a fold in progress copies zones by their sequence and
		// history: a batch has neither, so it waits for them to finish.
		if state.Moving != nil || pendingCausal(state, tx) || coldBusy(tx) {
			return fmt.Errorf("%w: a handoff is in progress", ErrNotReady)
		}
		if control, err = s.causalSnapshot(tx); err != nil {
			return err
		}
		usage, err = s.storedDataUsage(tx)
		return err
	})
	if err != nil || result.Already {
		return result, err
	}
	var old int64
	if replace {
		if old, err = s.zoneRowBytes(rows, m.Collection, m.Zone); err != nil {
			return result, err
		}
	}
	b, err := rows.db.BeginBulk(m.Collection, m.Zone, replace, m.Records)
	if errors.Is(err, zonelog.ErrNotEmpty) {
		err = ErrBulkOverlap
	}
	if err != nil {
		return result, err
	}
	defer b.Abort()
	note, _ := json.Marshal(result.BulkReceipt)
	if err := b.Also(zonelog.Record{Collection: zonelog.Control, Location: "@", ID: bulkReceiptID(result.Batch), Payload: note}); err != nil {
		return result, err
	}
	if err := s.writeBulkRows(ctx, r, b, control, &result); err != nil {
		return result, err
	}
	used := usage
	used.Owned += result.Bytes - old
	if used.PhysicalLoad() > s.capacity {
		return result, ErrDataCapacity
	}
	result.Replaced, result.At = b.Replaced(), time.Now().UTC()
	// The cut: zonelog first, then bbolt. A crash between them leaves the
	// rows and their receipt in zonelog; Open counts them (reconcileBulk).
	s.rowsMu.Lock()
	defer s.rowsMu.Unlock()
	if err := b.Commit(); err != nil {
		return result, err
	}
	return result, s.db.Update(func(tx *bolt.Tx) error {
		return s.noteBulk(tx, result.BulkReceipt, result.Bytes-old)
	})
}

// IngestBulkStream installs a batch sent as a tar stream (bulk.Pack). Its
// files are spooled beside the store, checked while IngestBulk reads them,
// then removed. A batch already installed is answered after its manifest.
func (s *Store) IngestBulkStream(ctx context.Context, body io.Reader, replace bool) (BulkResult, error) {
	if s.engine != EngineZonelog {
		return BulkResult{}, ErrBulkEngine
	}
	dir, err := os.MkdirTemp(filepath.Dir(s.db.Path()), filepath.Base(s.db.Path())+spoolSuffix)
	if err != nil {
		return BulkResult{}, err
	}
	defer os.RemoveAll(dir)
	var known BulkResult
	_, err = bulk.Unpack(body, dir, func(m bulk.Manifest) error {
		return s.db.View(func(tx *bolt.Tx) error {
			if raw := bulkReceipt(tx, m.ID()); raw != nil {
				known.Already = true
				return errors.Join(json.Unmarshal(raw, &known.BulkReceipt), bulk.ErrKnown)
			}
			return nil
		})
	})
	switch {
	case known.Already && errors.Is(err, bulk.ErrKnown):
		return known, nil
	case err != nil:
		return BulkResult{}, fmt.Errorf("%w: %v", ErrBulkInvalid, err)
	}
	r, closer, err := bulk.OpenDir(dir)
	if err != nil {
		return BulkResult{}, fmt.Errorf("%w: %v", ErrBulkInvalid, err)
	}
	defer closer.Close()
	return s.IngestBulk(ctx, r, replace)
}

// spoolSuffix names the directories of batches being received; Open removes
// what a crash left of them.
const spoolSuffix = ".bulk-"

func removeSpools(path string) error {
	spools, err := filepath.Glob(path + spoolSuffix + "*")
	for _, dir := range spools {
		err = errors.Join(err, os.RemoveAll(dir))
	}
	return err
}

func bulkReceiptID(batch string) string { return "bulk/" + batch }

// bulkReceipt is the stored receipt of a batch, or nil.
func bulkReceipt(tx *bolt.Tx, batch string) []byte {
	if b := tx.Bucket(metaBucket).Bucket(bulkBucket); b != nil {
		return b.Get([]byte(batch))
	}
	return nil
}

// noteBulk records an installed batch and what its rows changed in usage.
func (s *Store) noteBulk(tx *bolt.Tx, receipt BulkReceipt, delta int64) error {
	receipts, err := tx.Bucket(metaBucket).CreateBucketIfNotExists(bulkBucket)
	if err != nil {
		return err
	}
	if err := putJSON(receipts, []byte(receipt.Batch), receipt); err != nil {
		return err
	}
	usage, err := s.storedDataUsage(tx)
	if err != nil {
		return err
	}
	usage.Owned += delta
	if err := putJSON(tx.Bucket(metaBucket), usageKey, usage); err != nil {
		return err
	}
	return tx.Bucket(metaBucket).Put(rowBytesKey, number(uint64(storedRowBytes(tx)+delta)))
}

// writeBulkRows streams the batch into the segment, checking each record.
func (s *Store) writeBulkRows(ctx context.Context, r *bulk.Reader, b *zonelog.Bulk, control *causalSnapshot, result *BulkResult) error {
	collection := result.Collection
	var location string
	var scratch []byte
	for n := 0; ; n++ {
		if n%65536 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		row, more, err := r.Next()
		if err != nil {
			return fmt.Errorf("%w: %v", ErrBulkInvalid, err)
		}
		if !more {
			return nil
		}
		if n == 0 || row.Location != location {
			location = row.Location
			z, err := protocol.NewZoneKey(collection, location)
			if err != nil {
				return err
			}
			if err := s.writableIn(control, z); err != nil {
				return fmt.Errorf("zone %s/%s: %w", collection, location, err)
			}
			result.Zones++
		}
		if row.Weight != 0 && row.Weight != 1 {
			return fmt.Errorf("record %s/%s: weight %v: records carry no weight yet", location, row.ID, row.Weight)
		}
		if len(row.Metrics) > maxColumns {
			return fmt.Errorf("record %s/%s: %d metrics, a batch takes at most %d", location, row.ID, len(row.Metrics), maxColumns)
		}
		payload, err := canonicalPayload(row.Payload)
		if err != nil {
			return fmt.Errorf("record %s/%s: payload: %w", location, row.ID, err)
		}
		size, err := recordSize(&scratch, collection, location, row.ID, row.Metrics, len(payload))
		if err != nil {
			return fmt.Errorf("record %s/%s: %w", location, row.ID, err)
		}
		result.Bytes += int64(1 + len(row.ID) + size)
		if err := b.Add(zonelog.Record{Location: location, ID: row.ID, Metrics: row.Metrics, Payload: payload}); err != nil {
			return err
		}
	}
}

// zoneRowBytes is what the rows of a zone take against capacity.
func (s *Store) zoneRowBytes(rows *zonelogRows, collection, zone string) (int64, error) {
	var total int64
	var failed error
	err := rows.db.ScanWith(collection, zone, nil, loader(false), func(rec zonelog.Record, size int) bool {
		r, err := logRow(rec, size)
		if failed = err; err != nil {
			return false
		}
		total += int64(1 + len(r.id) + r.size)
		return true
	})
	return total, errors.Join(err, failed)
}

// reconcileBulk finishes, at open, a batch whose cut is in zonelog and not
// yet in bbolt: it records the receipt and recounts the rows.
func (s *Store) reconcileBulk() error {
	rows, ok := s.rows.(*zonelogRows)
	if !ok {
		return nil
	}
	var missing []BulkReceipt
	err := s.db.View(func(tx *bolt.Tx) error {
		var failed error
		err := rows.db.Scan(zonelog.Control, "@", nil, func(rec zonelog.Record) bool {
			batch, ok := strings.CutPrefix(rec.ID, "bulk/")
			if ok && bulkReceipt(tx, batch) == nil {
				var receipt BulkReceipt
				failed = json.Unmarshal(rec.Payload, &receipt)
				missing = append(missing, receipt)
			}
			return failed == nil
		})
		return errors.Join(err, failed)
	})
	if err != nil || len(missing) == 0 {
		return err
	}
	var total int64
	for _, collection := range rows.db.Collections() {
		n, err := s.zoneRowBytes(rows, collection, "@")
		if err != nil {
			return err
		}
		total += n
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		delta := total - storedRowBytes(tx)
		for i, receipt := range missing {
			if i > 0 {
				delta = 0
			}
			if err := s.noteBulk(tx, receipt, delta); err != nil {
				return err
			}
		}
		return nil
	})
}

// canonicalPayload checks that a payload is JSON and returns it in the form
// a write stores: compact, HTML escaped. Most payloads already are.
func canonicalPayload(p []byte) ([]byte, error) {
	if len(p) == 0 {
		return nil, nil
	}
	plain := true
	for _, c := range p {
		if c <= ' ' || c == '<' || c == '>' || c == '&' || c == 0xE2 {
			plain = false
			break
		}
	}
	if plain && json.Valid(p) {
		return p, nil
	}
	return json.Marshal(json.RawMessage(p))
}

// recordSize is the length of the JSON of a record as reads produce it,
// without marshalling it: a bulk counts its bytes as writes do.
func recordSize(scratch *[]byte, collection, location, id string, metrics []float64, payload int) (int, error) {
	size := len(`{"Collection":,"Location":,"ID":,"Metrics":,"Deleted":false}`) + jsonString(collection) + jsonString(location) + jsonString(id)
	if len(metrics) == 0 {
		size += len("null")
	} else {
		size += 1 + len(metrics) // brackets and commas
		for _, v := range metrics {
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return 0, fmt.Errorf("metric %v is not a JSON number", v)
			}
			*scratch = appendJSONFloat((*scratch)[:0], v)
			size += len(*scratch)
		}
	}
	if payload > 0 {
		size += payloadField + payload
	}
	return size, nil
}

func jsonString(s string) int {
	for i := range len(s) {
		if c := s[i]; c < 0x20 || c > 0x7e || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' {
			raw, _ := json.Marshal(s)
			return len(raw)
		}
	}
	return len(s) + 2
}

// appendJSONFloat formats a float64 as encoding/json does.
func appendJSONFloat(b []byte, f float64) []byte {
	format := byte('f')
	if abs := math.Abs(f); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	b = strconv.AppendFloat(b, f, format, -1, 64)
	if n := len(b); format == 'e' && n >= 4 && b[n-4] == 'e' && b[n-3] == '-' && b[n-2] == '0' {
		b[n-2] = b[n-1]
		b = b[:n-1]
	}
	return b
}

// BulkReceipts lists the installed batches.
func (s *Store) BulkReceipts() ([]BulkReceipt, error) {
	var out []BulkReceipt
	err := s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(metaBucket).Bucket(bulkBucket)
		if b == nil {
			return nil
		}
		return b.ForEach(func(_, raw []byte) error {
			var receipt BulkReceipt
			err := json.Unmarshal(raw, &receipt)
			out = append(out, receipt)
			return err
		})
	})
	return out, err
}
