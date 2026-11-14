package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/indexus/go-indexus-core/internal/prep"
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
	Batch      string // content key: the collection and the hashes of the parts
	Source     string // the manifest's id: what the batch was made from
	Collection string
	Zone       string // every record is at or below it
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

// BatchKey names a batch by its content: the same parts for the same
// collection are the same batch, whatever produced them.
func BatchKey(m prep.Manifest) string {
	h := sha256.New()
	fmt.Fprintf(h, "%s\x00%s\x00%d", m.Format, m.Collection, m.Metrics)
	for _, p := range m.Parts {
		fmt.Fprintf(h, "\x00%s", p.SHA256)
	}
	return hex.EncodeToString(h.Sum(nil)[:16])
}

// batchZone is the deepest zone that holds every record of a batch: the
// common prefix of its first and last location.
func batchZone(m prep.Manifest) (string, error) {
	if len(m.Parts) == 0 {
		return "", fmt.Errorf("%w: a batch without parts", ErrBulkInvalid)
	}
	first, _, _ := strings.Cut(m.Parts[0].First, "/")
	last, _, _ := strings.Cut(m.Parts[len(m.Parts)-1].Last, "/")
	n := 0
	for n < len(first) && n < len(last) && first[n] == last[n] && first != "@" {
		n++
	}
	if n == 0 {
		return "@", nil
	}
	return first[:n], nil
}

// IngestBulk installs a prepared batch (docs/ingest/pipeline.md, IXP1 parts)
// from the directory dir, for one collection, in one cut. It reads and checks
// the whole batch first: part hashes, block CRCs, key order, record count,
// the zone sums of zones.ixp at its shallowest depth, and the writable
// authority of this disk for every zone a record is in, under the write lock,
// so no write, fence or handoff commits meanwhile; readers go on. Without
// replace the batch's zone must hold no record here; with replace the batch
// is the zone's new content. The rows go into one zonelog segment; nothing
// is visible before the manifest rename, and the receipt is a row of the same
// cut. The batch gets no history, no per-record receipt and no sequence: a
// later write to one of its records starts the history of that zone. The
// same batch again is a no-op.
func (s *Store) IngestBulk(ctx context.Context, dir string, replace bool) (BulkResult, error) {
	rows, ok := s.rows.(*zonelogRows)
	if !ok {
		return BulkResult{}, ErrBulkEngine
	}
	m, err := prep.ReadManifest(dir)
	if err != nil {
		return BulkResult{}, fmt.Errorf("%w: %v", ErrBulkInvalid, err)
	}
	zone, err := batchZone(m)
	if err == nil {
		_, err = protocol.NewZoneKey(m.Collection, zone)
	}
	if err != nil || m.Metrics > maxColumns || m.Records > math.MaxInt64 {
		return BulkResult{}, fmt.Errorf("%w: %s %s: %v (at most %d metrics)", ErrBulkInvalid, m.Collection, zone, err, maxColumns)
	}
	result := BulkResult{BulkReceipt: BulkReceipt{Batch: BatchKey(m), Source: m.ID, Collection: m.Collection, Zone: zone, Replace: replace, Records: int64(m.Records)}}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	var control *causalSnapshot
	var usage protocol.ResourceCounters
	err = s.db.View(func(tx *bolt.Tx) error {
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
		if old, err = s.zoneRowBytes(rows, m.Collection, zone); err != nil {
			return result, err
		}
	}
	b, err := rows.db.BeginBulk(m.Collection, zone, replace, result.Records)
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
	if err := s.writeBulkRows(ctx, dir, m, b, control, &result); err != nil {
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
func (s *Store) writeBulkRows(ctx context.Context, dir string, m prep.Manifest, b *zonelog.Bulk, control *causalSnapshot, result *BulkResult) error {
	// The sums of zones.ixp at its shallowest depth are checked against the
	// records, as a reader that computed them independently would.
	var check map[prep.Head]*prep.Row
	sums := map[prep.Head]*prep.Row{}
	depth := 0
	if m.Zones != nil {
		var err error
		if check, depth, err = shallowZones(dir, m); err != nil {
			return fmt.Errorf("%w: %v", ErrBulkInvalid, err)
		}
	}
	var head prep.Head
	location, n := "", 0
	err := prep.Each(dir, m, func(row prep.Row) error {
		if n++; n%65536 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if n == 1 || row.Head != head {
			head, location = row.Head, row.Head.Location()
			z, err := protocol.NewZoneKey(m.Collection, location)
			if err != nil {
				return fmt.Errorf("%w: %v", ErrBulkInvalid, err)
			}
			if err := s.writableIn(control, z); err != nil {
				return fmt.Errorf("zone %s/%s: %w", m.Collection, location, err)
			}
			result.Zones++
		}
		if row.Weight != 0 && row.Weight != 1 {
			return fmt.Errorf("%w: record %s/%s: weight %v: records carry no weight yet", ErrBulkInvalid, location, row.ID, row.Weight)
		}
		for _, v := range row.Metrics {
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return fmt.Errorf("%w: record %s/%s: metric %v is not a number", ErrBulkInvalid, location, row.ID, v)
			}
		}
		payload, err := canonicalPayload(row.Payload)
		if err != nil {
			return fmt.Errorf("%w: record %s/%s: payload: %v", ErrBulkInvalid, location, row.ID, err)
		}
		if check != nil && depth <= head.Depth() {
			z := sums[head.Prefix(depth)]
			if z == nil {
				z = &prep.Row{Metrics: make([]float64, 1+m.Metrics)}
				sums[head.Prefix(depth)] = z
			}
			z.Weight += max(row.Weight, 1)
			z.Metrics[0]++
			for j, v := range row.Metrics {
				z.Metrics[1+j] += v
			}
		}
		result.Bytes += int64(1 + len(row.ID) + logSize(len(row.Metrics), len(payload)))
		return b.AddHead(head[:], row.ID, 1, row.Metrics, payload)
	})
	if err != nil {
		if !errors.Is(err, ErrBulkInvalid) && !errors.Is(err, ErrNotOwner) && !errors.Is(err, ErrFrozen) && !errors.Is(err, ErrNotReady) && ctx.Err() == nil {
			err = fmt.Errorf("%w: %v", ErrBulkInvalid, err)
		}
		return err
	}
	if len(sums) != len(check) {
		return fmt.Errorf("%w: %d zones of depth %d hold records, zones.ixp has %d", ErrBulkInvalid, len(sums), depth, len(check))
	}
	for at, want := range check {
		got := sums[at]
		if got == nil || !near(got.Weight, want.Weight) || !slices.EqualFunc(got.Metrics, want.Metrics, near) {
			return fmt.Errorf("%w: zone %s of zones.ixp does not sum its records", ErrBulkInvalid, at.Location())
		}
	}
	return nil
}

// near allows float sums added in another order to differ in the last bits.
func near(a, b float64) bool {
	return a == b || math.Abs(a-b) <= 1e-9*max(math.Abs(a), math.Abs(b))
}

// shallowZones reads the rows of zones.ixp at its shallowest depth.
func shallowZones(dir string, m prep.Manifest) (map[prep.Head]*prep.Row, int, error) {
	pr, f, err := prep.OpenFile(filepath.Join(dir, m.Zones.File))
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, io.NewSectionReader(f, 0, 1<<62)); err != nil || hex.EncodeToString(h.Sum(nil)) != m.Zones.SHA256 {
		return nil, 0, errors.Join(err, errors.New("zones.ixp: sha256 differs from the manifest"))
	}
	if pr.M != m.Metrics+1 {
		return nil, 0, fmt.Errorf("zones.ixp has %d columns", pr.M)
	}
	depth := m.Zones.Depths[0]
	out := map[prep.Head]*prep.Row{}
	err = pr.Each(func(r prep.Row) error {
		if r.Head.Depth() == depth {
			out[r.Head] = &prep.Row{Head: r.Head, Weight: r.Weight, Metrics: slices.Clone(r.Metrics)}
		}
		return nil
	})
	return out, depth, err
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
