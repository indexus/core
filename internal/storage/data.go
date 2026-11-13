package storage

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

var (
	ErrFrozen       = errors.New("durable owner fence is closed")
	ErrNotOwner     = errors.New("local disk does not hold writable authority")
	ErrSequence     = errors.New("noncontiguous or conflicting mutation sequence")
	ErrDataCapacity = errors.New("durable data capacity exceeded")
	ErrMissingData  = errors.New("active owner has no durable topology; restore its data before restart")
)
var (
	liveBucket       = []byte("live")
	historyBucket    = []byte("history")
	operationsBucket = []byte("operations")
	stagingBucket    = []byte("staging")
	// transferBucket holds the frozen snapshots of each pending transfer, keyed
	// by operation then zone. Embedding them in the causal state blob made every
	// state read or write during a transfer proportional to the moving region.
	transferBucket = []byte("transfer-snapshots")
	metaBucket     = []byte("meta")
	sequenceKey    = []byte("sequence")
	viewKey        = []byte("view")
	usageKey       = []byte("data-usage")
)

// Record is canonical persisted user state. Transfer-control flags are not user
// data. A tombstone remains in the snapshot so a retry cannot resurrect a delete.
type Record struct {
	Collection string
	Location   string
	ID         string
	Metrics    []float64
	Deleted    bool
	// Keep opaque content last: metric projections read only the canonical header.
	Payload json.RawMessage `json:",omitempty"`
}
type Mutation struct {
	RequestID string
	Seq       uint64
	Record    Record
}
type Snapshot struct {
	Zone     protocol.ZoneKey
	Seq      uint64
	Records  []Record
	Requests []RequestReceipt
}

// RequestReceipt retains replay identity, not a second copy of the old value.
// A matching retry supplies the value and reconstructs its original Mutation.
// These receipts are retained indefinitely; no session expiry is implied.
type RequestReceipt struct {
	Digest     [32]byte
	RequestID  string
	Seq        uint64
	Collection string
	Location   string
}

func requestReceipt(m Mutation, recordDigest [32]byte) RequestReceipt {
	return RequestReceipt{Digest: recordDigest, RequestID: m.RequestID, Seq: m.Seq, Collection: m.Record.Collection, Location: m.Record.Location}
}

type stageHeader struct {
	Source         string
	SnapshotDigest [32]byte
	SnapshotSeq    uint64
	Certified      *ZoneSeal
}

// Store persists owner mutations and transfer fences in atomic Bolt
// transactions. Open uses fsynced commits; benchmark-only options may relax
// physical durability without changing transaction contents.
type Store struct {
	planningTotalsCache atomic.Pointer[planningTotalsSnapshot]
	causalCache         atomic.Pointer[causalSnapshot]
	causalPrevious      atomic.Pointer[causalSnapshot]
	causalFacts         atomic.Pointer[causalKnowledge]
	causalCacheMu       sync.Mutex
	db                  *bolt.DB
	writes              *diskBatch
	node                string
	cluster             string
	capacity            int64
	// omitHistory keeps the live record and the retry receipt, and does not
	// append the mutation log. A later handoff cannot replay that backlog.
	omitHistory bool
}

// Options changes physical commit scheduling, never logical transaction
// contents. NoSync is only suitable for benchmarks where power-loss durability
// is deliberately excluded. BatchWrites keeps ACK-after-commit while allowing
// concurrent applies to share one Bolt transaction and one fsync.
type Options struct {
	// PageSize applies only to a new database. Zero keeps the platform default.
	PageSize    int
	NoSync      bool
	BatchWrites bool
	BatchSize   int
	BatchDelay  time.Duration
	// Admission bounds queued plus in-flight writes independently of BatchSize.
	// Zero selects bounded defaults; bytes measures retained request weight,
	// not total process RSS or physical disk consumption.
	MaxPendingWrites int
	MaxPendingBytes  int64
	// OmitHistory skips the per-zone mutation log. Live values and retry
	// receipts stay. Catch-up of a peer that missed those writes cannot replay
	// them and must copy the current records instead.
	OmitHistory bool
}

func Open(path, node, cluster string, capacity int64) (*Store, error) {
	return OpenWithOptions(path, node, cluster, capacity, Options{
		BatchWrites: true,
		BatchSize:   256,
		BatchDelay:  2 * time.Millisecond,
	})
}

func OpenWithOptions(path, node, cluster string, capacity int64, options Options) (*Store, error) {
	if path == "" || node == "" || cluster == "" || capacity <= 0 || options.MaxPendingWrites < 0 || options.MaxPendingBytes < 0 {
		return nil, fmt.Errorf("durable data configuration incomplete")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	// Reserve virtual address space, not RAM or disk. Remapping while a long
	// inventory read is open otherwise stalls both commits and new readers.
	// Leave room for B-tree/transaction overhead beyond the logical data quota.
	mmapSize := int(min(capacity, 32<<30, int64(^uint(0)>>1)/2) * 2)
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second, PageSize: options.PageSize, InitialMmapSize: mmapSize, NoSync: options.NoSync, NoGrowSync: options.NoSync, NoFreelistSync: options.NoSync})
	if err != nil {
		return nil, err
	}
	if options.BatchWrites {
		if options.BatchSize > 0 {
			db.MaxBatchSize = options.BatchSize
		}
		db.MaxBatchDelay = max(options.BatchDelay, 0)
	}
	s := &Store{db: db, node: node, cluster: cluster, capacity: capacity, omitHistory: options.OmitHistory}
	// Even ungrouped mode uses the same bounded admission path. A group of
	// one with no delay preserves its one-request-per-transaction semantics.
	size, delay := 1, time.Duration(0)
	if options.BatchWrites {
		size, delay = db.MaxBatchSize, db.MaxBatchDelay
	}
	s.writes = newDiskBatchWithLimits(db, size, delay, options.MaxPendingWrites, options.MaxPendingBytes)
	err = db.Update(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{liveBucket, historyBucket, operationsBucket, stagingBucket, metaBucket, transferBucket} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return err
			}
		}
		meta := tx.Bucket(metaBucket)
		identity := []byte(cluster + "\x00" + node)
		if meta.Get([]byte("identity")) == nil {
			if err := meta.Put(storageFormatKey, storageFormat); err != nil {
				return err
			}
		} else if !bytes.Equal(meta.Get(storageFormatKey), storageFormat) {
			return fmt.Errorf("unsupported storage format: explicit rebuild required")
		}

		if old := meta.Get([]byte("identity")); old != nil && !bytes.Equal(old, identity) {
			return ErrWrongCluster
		}
		if meta.Get([]byte("storage-id")) == nil {
			var id [16]byte
			if _, err := rand.Read(id[:]); err != nil {
				return err
			}
			if err := meta.Put([]byte("storage-id"), []byte(hex.EncodeToString(id[:]))); err != nil {
				return err
			}
		}
		if err := meta.Put([]byte("identity"), identity); err != nil {
			return err
		}

		// Usage is committed atomically with every mutation and transfer.
		// A restart must not walk every bucket and fault the whole file into
		// RAM merely to recompute the same durable counters.
		used, err := storedDataUsage(tx)
		if err != nil {
			return err
		}
		return s.persistCapacity(tx, used)
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}
func (s *Store) Identity() (string, error) {
	var id string
	err := s.db.View(func(tx *bolt.Tx) error { id = string(tx.Bucket(metaBucket).Get([]byte("storage-id"))); return nil })
	return id, err
}
func (s *Store) Close() error {
	if s.writes != nil {
		s.writes.close()
	}
	return s.db.Close()
}
func zoneBytes(z protocol.ZoneKey) []byte { return []byte(sealKey(z)) }
func number(n uint64) []byte              { var out [8]byte; binary.BigEndian.PutUint64(out[:], n); return out[:] }
func sequence(b *bolt.Bucket) uint64 {
	if b == nil {
		return 0
	}
	v := b.Get(sequenceKey)
	if len(v) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(v)
}
func putJSON(b interface{ Put([]byte, []byte) error }, key []byte, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return b.Put(key, raw)
}
func readJSON(b interface{ Get([]byte) []byte }, key []byte, v any) error {
	raw := b.Get(key)
	if raw == nil {
		return fmt.Errorf("missing durable field %s", key)
	}
	return json.Unmarshal(raw, v)
}
func zoneBucket(parent *bolt.Bucket, z protocol.ZoneKey) (*bolt.Bucket, error) {
	return parent.CreateBucketIfNotExists(zoneBytes(z))
}
func recordZone(r Record) (protocol.ZoneKey, error) {
	if r.ID == "" {
		return protocol.ZoneKey{}, fmt.Errorf("record identity required")
	}
	return protocol.NewZoneKey(r.Collection, r.Location)
}
func dataView(tx *bolt.Tx) (*protocol.View, error) {
	var t Topology
	if err := readJSON(tx.Bucket(metaBucket), viewKey, &t); err != nil {
		return nil, err
	}
	return t.View()
}
func (s *Store) Write(requestID string, r Record) (Mutation, error) {
	mutation, _, err := s.Apply(requestID, r)
	return mutation, err
}

// Apply reports whether this call committed a new mutation, for pressure
// metering. Replayed requests must not be counted as newly accepted writes.
func (s *Store) Apply(requestID string, r Record) (Mutation, bool, error) {
	mutation, _, applied, err := s.ApplyRecord(requestID, r)
	return mutation, applied, err
}

// ApplyRecord also returns the record previously stored under the same ID when
// a new mutation commits. Derived summaries update by exact delta from it
// instead of rescanning the zone after every write.
func (s *Store) ApplyRecord(requestID string, r Record) (Mutation, *Record, bool, error) {
	return s.ApplyRecordContext(context.Background(), requestID, r)
}

// ApplyRecordContext observes cancellation before admission. After admission it
// returns the actual committed/refused result, even if the caller disconnects;
// retrying the same RequestID remains idempotent.
func (s *Store) ApplyRecordContext(ctx context.Context, requestID string, r Record) (Mutation, *Record, bool, error) {
	if err := ctx.Err(); err != nil {
		return Mutation{}, nil, false, err
	}
	applied := false
	var result Mutation
	var previous *Record
	z, err := recordZone(r)
	if err != nil {
		return result, nil, false, err
	}
	if requestID == "" {
		return result, nil, false, fmt.Errorf("mutation identity required")
	}
	// Encode immutable input before acquiring Bolt's single writer. Reuse
	// these bytes for both request identity and canonical stored data.
	recordRaw, err := json.Marshal(r)
	if err != nil {
		return result, nil, false, err
	}
	requestDigest := sha256.Sum256(recordRaw)
	zoneKey, requestKey, recordKey := zoneBytes(z), []byte(requestID), []byte(r.ID)
	// Cheap read of authority before taking the write lock: a frozen or
	// non-owned zone must not queue behind handoff disk work. The Batch path
	// still re-checks under the write lock.
	if err := s.db.View(func(tx *bolt.Tx) error { return s.causalWritable(tx, z) }); err != nil {
		return result, nil, false, err
	}
	// refuse is set when this write cannot proceed but must not fail its
	// group: returning an error from a callback aborts every other write
	// grouped in the same batch. Under a handoff freeze that means one frozen
	// zone stalls every concurrent write on the same disk, the open-loop
	// generator queue explodes, and the handoff itself starves for the write
	// lock. Soft-refuse keeps the batch commit for siblings and surfaces the
	// refusal only to this caller.
	var refuse error
	apply := func(tx *bolt.Tx) error {
		// The group committer may replay a callback when another one fails.
		// Reset caller-visible state before every execution.
		applied = false
		previous = nil
		result = Mutation{}
		refuse = nil
		meta := tx.Bucket(metaBucket)
		if err := s.causalWritable(tx, z); err != nil {
			refuse = err
			return nil
		}
		ops := tx.Bucket(operationsBucket)
		if raw := ops.Get(requestKey); raw != nil {
			var old RequestReceipt
			if err := json.Unmarshal(raw, &old); err != nil {
				return err
			}
			if old.Digest != requestDigest || old.RequestID != requestID || old.Collection != r.Collection || old.Location != r.Location {
				refuse = ErrConflict
				return nil
			}
			result = Mutation{RequestID: requestID, Seq: old.Seq, Record: r}
			return nil
		}
		usage, err := storedDataUsage(tx)
		if err != nil {
			return err
		}
		live := tx.Bucket(liveBucket)
		newLiveZone := live.Bucket(zoneKey) == nil
		b, err := zoneBucket(live, z)
		if err != nil {
			return err
		}
		if newLiveZone {
			usage.Owned += int64(len(zoneKey))
		}
		if sequence(b) == ^uint64(0) {
			return ErrSequence
		}
		planning, err := planningCountersForApply(tx, zoneKey, b, newLiveZone)
		if err != nil {
			return err
		}
		result = Mutation{requestID, sequence(b) + 1, r}
		recordEntry := zoneRecords(b).entry(recordKey)
		oldRecord := recordEntry.value
		if oldRecord != nil {
			var prior Record
			if err := json.Unmarshal(oldRecord, &prior); err != nil {
				return err
			}
			previous = &prior
		}
		if err := planning.replaceRecord(oldRecord, previous, recordRaw, r); err != nil {
			return err
		}
		usage.Owned += recordEntry.delta(recordRaw)
		if err := recordEntry.put(recordRaw); err != nil {
			return err
		}
		usage.Owned += entryDelta(b, sequenceKey, number(result.Seq))
		if err := b.Put(sequenceKey, number(result.Seq)); err != nil {
			return err
		}
		if !s.omitHistory {
			history := tx.Bucket(historyBucket)
			newHistoryZone := history.Bucket(zoneKey) == nil
			log, err := history.CreateBucketIfNotExists(zoneKey)
			if err != nil {
				return err
			}
			if newHistoryZone {
				usage.Owned += int64(len(zoneKey))
			}
			mutationRaw, err := json.Marshal(result)
			if err != nil {
				return err
			}
			usage.Owned += entryDelta(log, number(result.Seq), mutationRaw)
			if err := log.Put(number(result.Seq), mutationRaw); err != nil {
				return err
			}
		}
		zoneOps := zoneOperations(b)
		operationRaw, err := json.Marshal(requestReceipt(result, requestDigest))
		if err != nil {
			return err
		}
		requestEntry := zoneOps.entry(requestKey)
		if err := planning.replaceRequest(requestEntry.value, operationRaw); err != nil {
			return err
		}
		usage.Owned += requestEntry.delta(operationRaw)
		if err := requestEntry.put(operationRaw); err != nil {
			return err
		}
		usage.Owned += entryDelta(ops, requestKey, operationRaw)
		if err := ops.Put(requestKey, operationRaw); err != nil {
			return err
		}
		planning.seq = result.Seq
		if err := putPlanningCounters(tx, zoneKey, planning); err != nil {
			return err
		}
		if usage.PhysicalLoad() > s.capacity {
			return ErrDataCapacity
		}
		if err := putJSON(meta, usageKey, usage); err != nil {
			return err
		}
		if err := noteColdWrite(tx); err != nil {
			return err
		}
		applied = true
		if newLiveZone {
			if err := s.noteMigrationZone(tx, z); err != nil {
				return err
			}
		}
		return nil
	}
	// Weight includes encoded data, retained metric storage, identities and
	// callback bookkeeping. It is an admission budget, not an RSS estimator.
	weight := int64(len(recordRaw)+len(zoneKey)+len(requestKey)+len(recordKey)+len(r.Collection)+len(r.Location)+len(r.ID)) + int64(len(r.Metrics))*8 + 256
	err = s.writes.submit(ctx, weight, apply)
	if err == nil {
		err = refuse
	}
	if err != nil || !applied {
		previous = nil
	}
	return result, previous, applied && err == nil, err
}
func applyRecord(b *bolt.Bucket, m Mutation) error {
	if err := putJSON(zoneRecords(b), []byte(m.Record.ID), m.Record); err != nil {
		return err
	}
	return b.Put(sequenceKey, number(m.Seq))
}
func snapshot(b *bolt.Bucket, z protocol.ZoneKey, includeRequests bool) (Snapshot, error) {
	return snapshotContext(context.Background(), b, z, includeRequests)
}
func snapshotContext(ctx context.Context, b *bolt.Bucket, z protocol.ZoneKey, includeRequests bool) (Snapshot, error) {
	snap := Snapshot{Zone: z, Seq: sequence(b), Records: []Record{}}
	if b == nil {
		return snap, nil
	}
	err := zoneRecords(b).ForEach(func(_, value []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		var r Record
		if err := json.Unmarshal(value, &r); err != nil {
			return err
		}
		snap.Records = append(snap.Records, r)
		return nil
	})
	if err != nil {
		return snap, err
	}
	if ops := zoneOperations(b); includeRequests && ops != nil {
		err = ops.ForEach(func(_, raw []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			var op RequestReceipt
			if err := json.Unmarshal(raw, &op); err != nil {
				return err
			}
			snap.Requests = append(snap.Requests, op)
			return nil
		})
	}
	return snap, err
}
func (snap Snapshot) Seal() (ZoneSeal, error) {
	records := append([]Record(nil), snap.Records...)
	sort.Slice(records, func(i, j int) bool { return records[i].ID < records[j].ID })
	var items int64
	for i, r := range records {
		z, err := recordZone(r)
		if err != nil {
			return ZoneSeal{}, err
		}
		if z != snap.Zone || i > 0 && records[i-1].ID == r.ID {
			return ZoneSeal{}, ErrConflict
		}
		if !r.Deleted {
			items++
		}
	}
	requests := append([]RequestReceipt(nil), snap.Requests...)
	sort.Slice(requests, func(i, j int) bool { return requests[i].RequestID < requests[j].RequestID })
	for i, op := range requests {
		z, err := protocol.NewZoneKey(op.Collection, op.Location)
		if err != nil || z != snap.Zone || op.RequestID == "" || op.Seq == 0 || op.Seq > snap.Seq || op.Digest == ([32]byte{}) {
			return ZoneSeal{}, ErrConflict
		}
		if i > 0 && requests[i-1].RequestID == op.RequestID {
			return ZoneSeal{}, ErrConflict
		}
	}
	raw, err := json.Marshal(struct {
		Records  []Record
		Requests []RequestReceipt
	}{records, requests})
	if err != nil {
		return ZoneSeal{}, err
	}
	return ZoneSeal{Zone: snap.Zone, Seq: snap.Seq, Digest: sha256.Sum256(raw), Items: items, Bytes: int64(len(raw))}, nil
}
func (s *Store) Snapshot(z protocol.ZoneKey) (Snapshot, error) {
	var out Snapshot
	err := s.db.View(func(tx *bolt.Tx) error {
		var err error
		out, err = snapshot(tx.Bucket(liveBucket).Bucket(zoneBytes(z)), z, true)
		return err
	})
	return out, err
}
func (s *Store) Inventory(includeRequests bool) ([]Snapshot, error) {
	return s.InventoryContext(context.Background(), includeRequests)
}
func (s *Store) InventoryContext(ctx context.Context, includeRequests bool) ([]Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []Snapshot
	err := s.db.View(func(tx *bolt.Tx) error {
		var err error
		out, err = s.inventoryScanContext(ctx, tx, includeRequests, nil, 0, nil)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// InventoryRegion lists the writable zones inside region only. A handoff
// re-reads its region several times while it chases live writes; decoding the
// rest of the disk on every pass made that cost proportional to the whole
// holder instead of the moving part.
func (s *Store) InventoryRegion(region causal.Region, includeRequests bool) ([]Snapshot, error) {
	var out []Snapshot
	err := s.db.View(func(tx *bolt.Tx) error {
		var err error
		out, err = s.inventoryScan(tx, includeRequests, nil, 0, func(id protocol.ID) bool { return region.Contains(id) })
		return err
	})
	return out, err
}

func (s *Store) inventory(includeRequests bool, query *protocol.ZoneKey, generation uint64) ([]Snapshot, error) {
	var out []Snapshot
	err := s.db.View(func(tx *bolt.Tx) error {
		var err error
		out, err = s.inventoryTx(tx, includeRequests, query, generation)
		return err
	})
	return out, err
}

func (s *Store) inventoryTx(tx *bolt.Tx, includeRequests bool, query *protocol.ZoneKey, generation uint64) ([]Snapshot, error) {
	return s.inventoryScan(tx, includeRequests, query, generation, nil)
}

func (s *Store) inventoryScan(tx *bolt.Tx, includeRequests bool, query *protocol.ZoneKey, generation uint64, within func(protocol.ID) bool) ([]Snapshot, error) {
	return s.inventoryScanContext(context.Background(), tx, includeRequests, query, generation, within)
}
func (s *Store) inventoryScanContext(ctx context.Context, tx *bolt.Tx, includeRequests bool, query *protocol.ZoneKey, generation uint64, within func(protocol.ID) bool) ([]Snapshot, error) {
	var out []Snapshot
	err := s.eachInventoryZoneContext(ctx, tx, query, generation, within, func(z protocol.ZoneKey, zone *bolt.Bucket) error {
		snap, err := snapshotContext(ctx, zone, z, includeRequests)
		if err != nil {
			return err
		}
		out = append(out, snap)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// eachInventoryZone centralizes selection of writable canonical zones. Derived
// planning metadata and full inventories use the same transaction-local gate.
func (s *Store) eachInventoryZone(tx *bolt.Tx, query *protocol.ZoneKey, generation uint64, within func(protocol.ID) bool, visit func(protocol.ZoneKey, *bolt.Bucket) error) error {
	return s.eachInventoryZoneContext(context.Background(), tx, query, generation, within, visit)
}
func (s *Store) eachInventoryZoneContext(ctx context.Context, tx *bolt.Tx, query *protocol.ZoneKey, generation uint64, within func(protocol.ID) bool, visit func(protocol.ZoneKey, *bolt.Bucket) error) error {
	v, err := dataView(tx)
	if err != nil {
		return err
	}
	if generation != 0 && generation != v.Generation {
		return ErrNotOwner
	}
	control, err := s.causalSnapshot(tx)
	if err != nil {
		return err
	}
	visitBucket := func(k, value []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if value != nil {
			return fmt.Errorf("invalid live zone bucket")
		}
		z, err := decodeZoneKey(k)
		if err != nil {
			return err
		}
		if query != nil && (query.Collection != z.Collection || (query.Location != "@" && !strings.HasPrefix(z.Location, query.Location))) {
			return nil
		}
		if within != nil && !within(z.ID) {
			return nil
		}
		if err := s.writableIn(control, z); err != nil {
			if errors.Is(err, ErrNotOwner) || errors.Is(err, ErrFrozen) || errors.Is(err, ErrNotReady) {
				return nil
			}
			return err
		}
		return visit(z, tx.Bucket(liveBucket).Bucket(k))
	}
	live := tx.Bucket(liveBucket)
	if query == nil {
		return live.ForEach(visitBucket)
	}
	prefix := []byte(query.Collection + "\x00")
	if query.Location != "@" {
		prefix = append(prefix, query.Location...)
	}
	cursor := live.Cursor()
	for k, value := cursor.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, value = cursor.Next() {
		if err := visitBucket(k, value); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (s *Store) Mutations(z protocol.ZoneKey, after, through uint64) ([]Mutation, error) {
	var out []Mutation
	err := s.db.View(func(tx *bolt.Tx) error {
		var err error
		out, err = mutationsTx(tx, z, after, through)
		return err
	})
	return out, err
}

// ZoneMutations is one zone's mirror backlog, so a handoff round can carry many
// zones in one request and one receiver transaction.
type ZoneMutations struct {
	Zone      protocol.ZoneKey
	Mutations []Mutation
}

// MutationRange asks for a zone's history after a sequence, through another.
type MutationRange struct {
	Zone           protocol.ZoneKey
	After, Through uint64
}

// MutationsBatch reads several zones' backlogs in one read transaction and
// omits zones with nothing pending. Diffuse data puts one record per zone: a
// handoff that opened a transaction per zone paid for the whole region twice.
func (s *Store) MutationsBatch(ranges []MutationRange) ([]ZoneMutations, error) {
	var out []ZoneMutations
	err := s.db.View(func(tx *bolt.Tx) error {
		for _, r := range ranges {
			mutations, err := mutationsTx(tx, r.Zone, r.After, r.Through)
			if err != nil {
				return err
			}
			if len(mutations) > 0 {
				out = append(out, ZoneMutations{Zone: r.Zone, Mutations: mutations})
			}
		}
		return nil
	})
	return out, err
}

func mutationsTx(tx *bolt.Tx, z protocol.ZoneKey, after, through uint64) ([]Mutation, error) {
	var out []Mutation
	if after > through {
		return nil, ErrSequence
	}
	log := tx.Bucket(historyBucket).Bucket(zoneBytes(z))
	for seq := after + 1; seq <= through && seq != 0; seq++ {
		if log == nil {
			return nil, ErrSequence
		}
		raw := log.Get(number(seq))
		if raw == nil {
			return nil, ErrSequence
		}
		var m Mutation
		if err := json.Unmarshal(raw, &m); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}

// Prepare atomically admits a batch, retaining existing mirror progress on retry.
func (s *Store) Prepare(transaction, source string, snapshots []Snapshot) (map[string]uint64, error) {
	progress := map[string]uint64{}
	err := s.db.Update(func(tx *bolt.Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		if state.Moving != nil || tx.Bucket(metaBucket).Get(coldDrainKey) != nil {
			return ErrNotReady
		}
		// Reserve even an empty region in the same transaction as admission.
		if _, err := tx.Bucket(stagingBucket).CreateBucketIfNotExists([]byte(transaction)); err != nil {
			return err
		}
		for _, snap := range snapshots {
			b, err := stagedZone(tx, transaction, snap.Zone)
			if errors.Is(err, ErrNotReady) {
				if err = stageSnapshot(tx, transaction, source, snap); err != nil {
					return err
				}
				progress[sealKey(snap.Zone)] = snap.Seq
			} else if err != nil {
				return err
			} else {
				var header stageHeader
				if err := readJSON(b, []byte("header"), &header); err != nil {
					return err
				}
				if header.Source != source {
					return ErrConflict
				}
				progress[sealKey(snap.Zone)] = sequence(b)
			}
		}
		return s.checkCapacity(tx)
	})
	if err != nil {
		return nil, err
	}
	return progress, nil
}

func stageSnapshot(tx *bolt.Tx, transaction, source string, snap Snapshot) error {
	seal, err := snap.Seal()
	if err != nil {
		return err
	}
	if transaction == "" || source == "" {
		return ErrConflict
	}
	session, err := tx.Bucket(stagingBucket).CreateBucketIfNotExists([]byte(transaction))
	if err != nil {
		return err
	}
	z, err := zoneBucket(session, snap.Zone)
	if err != nil {
		return err
	}
	expected := stageHeader{Source: source, SnapshotDigest: seal.Digest, SnapshotSeq: snap.Seq}
	if z.Get([]byte("header")) != nil {
		var old stageHeader
		if err := readJSON(z, []byte("header"), &old); err != nil {
			return err
		}
		if old.Source != source || old.SnapshotDigest != seal.Digest || old.SnapshotSeq != snap.Seq {
			return ErrConflict
		}
		return nil
	}
	for _, r := range snap.Records {
		if err := putJSON(zoneRecords(z), []byte(r.ID), r); err != nil {
			return err
		}
	}
	ops := zoneOperations(z)
	for _, op := range snap.Requests {
		if err := putJSON(ops, []byte(op.RequestID), op); err != nil {
			return err
		}
	}
	if _, err := z.CreateBucketIfNotExists([]byte("replays")); err != nil {
		return err
	}
	if err := putJSON(z, []byte("header"), expected); err != nil {
		return err
	}
	if err := z.Put(sequenceKey, number(snap.Seq)); err != nil {
		return err
	}
	return nil
}

func stagedZone(tx *bolt.Tx, transaction string, z protocol.ZoneKey) (*bolt.Bucket, error) {
	session := tx.Bucket(stagingBucket).Bucket([]byte(transaction))
	if session == nil {
		return nil, ErrNotReady
	}
	b := session.Bucket(zoneBytes(z))
	if b == nil {
		return nil, ErrNotReady
	}
	return b, nil
}
func (s *Store) Mirror(transaction string, z protocol.ZoneKey, mutations []Mutation) error {
	return s.MirrorBatch(transaction, []ZoneMutations{{Zone: z, Mutations: mutations}})
}

// MirrorBatch applies several zones' backlogs in one transaction. Each zone is
// checked exactly as by Mirror; a failure rolls back the whole batch.
func (s *Store) MirrorBatch(transaction string, batch []ZoneMutations) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		for _, part := range batch {
			if err := mirrorZone(tx, transaction, part.Zone, part.Mutations); err != nil {
				return err
			}
		}
		return s.checkCapacity(tx)
	})
}

func mirrorZone(tx *bolt.Tx, transaction string, z protocol.ZoneKey, mutations []Mutation) error {
	{
		b, err := stagedZone(tx, transaction, z)
		if err != nil {
			return err
		}
		var header stageHeader
		if err := readJSON(b, []byte("header"), &header); err != nil {
			return err
		}
		for _, m := range mutations {
			actual, err := recordZone(m.Record)
			if err != nil {
				return err
			}
			if actual != z {
				return ErrConflict
			}
			hash := digest(m)
			replays := b.Bucket([]byte("replays"))
			if m.Seq <= sequence(b) {
				if !bytes.Equal(replays.Get(number(m.Seq)), hash[:]) {
					// A retry may overlap the initial snapshot, whose request
					// receipts are durable even though mirror hashes start at S+1.
					var op RequestReceipt
					if m.Seq > header.SnapshotSeq || readJSON(zoneOperations(b), []byte(m.RequestID), &op) != nil || op.RequestID != m.RequestID || op.Seq != m.Seq || op.Collection != z.Collection || op.Location != z.Location || op.Digest != digest(m.Record) {
						return ErrSequence
					}
				}
				continue
			}
			if header.Certified != nil || m.Seq != sequence(b)+1 {
				return ErrSequence
			}
			ops := zoneOperations(b)
			if raw := ops.Get([]byte(m.RequestID)); raw != nil {
				return ErrConflict
			}
			if m.RequestID == "" {
				return ErrConflict
			}
			if err := putJSON(ops, []byte(m.RequestID), requestReceipt(m, digest(m.Record))); err != nil {
				return err
			}
			if err := applyRecord(b, m); err != nil {
				return err
			}
			if err := replays.Put(number(m.Seq), hash[:]); err != nil {
				return err
			}
		}
		return nil
	}
}
func (s *Store) Certify(transaction, source string, seal ZoneSeal) (Receipt, error) {
	receipts, err := s.CertifyBatch(transaction, source, []ZoneSeal{seal})
	if err != nil {
		return Receipt{}, err
	}
	return receipts[0], nil
}

func (s *Store) CertifyBatch(transaction, source string, seals []ZoneSeal) ([]Receipt, error) {
	receipts := make([]Receipt, 0, len(seals))
	err := s.db.Update(func(tx *bolt.Tx) error {
		for _, seal := range seals {
			if err := certifyZone(tx, transaction, source, seal); err != nil {
				return err
			}
			receipts = append(receipts, Receipt{Source: source, Target: s.node, Seal: seal})
		}
		return s.checkCapacity(tx)
	})
	if err != nil {
		return nil, err
	}
	return receipts, nil
}

func certifyZone(tx *bolt.Tx, transaction, source string, seal ZoneSeal) error {
	b, err := stagedZone(tx, transaction, seal.Zone)
	if err != nil {
		return err
	}
	var header stageHeader
	if err := readJSON(b, []byte("header"), &header); err != nil {
		return err
	}
	if header.Source != source {
		return ErrConflict
	}
	snap, err := snapshot(b, seal.Zone, true)
	if err != nil {
		return err
	}
	actual, err := snap.Seal()
	if err != nil {
		return err
	}
	if actual != seal {
		return ErrSequence
	}
	header.Certified = &seal
	if err := putJSON(b, []byte("header"), header); err != nil {
		return err
	}
	return nil
}

// checkCapacity bounds encoded keys and values of every data allocation,
// including retry receipts, mutation logs and staging. B-tree pages and control
// metadata need additional filesystem headroom; this is not a filesystem quota.
func bucketBytes(b *bolt.Bucket) (int64, error) {
	var used int64
	err := b.ForEach(func(k, v []byte) error {
		used += int64(len(k)) + int64(len(v))
		if v == nil {
			child, err := bucketBytes(b.Bucket(k))
			if err != nil {
				return err
			}
			used += child
		}
		return nil
	})
	return used, err
}
func dataUsage(tx *bolt.Tx) (protocol.ResourceCounters, error) {
	var out protocol.ResourceCounters
	for _, name := range [][]byte{liveBucket, historyBucket, operationsBucket, stagingBucket} {
		used, err := bucketBytes(tx.Bucket(name))
		if err != nil {
			return out, err
		}
		if bytes.Equal(name, stagingBucket) {
			out.Staging += used
		} else {
			out.Owned += used
		}
	}
	if transfers := tx.Bucket(transferBucket); transfers != nil {
		used, err := bucketBytes(transfers)
		if err != nil {
			return out, err
		}
		out.Staging += used
	}
	// Activation copies incoming operation receipts into the node-wide replay
	// ledger. Reserve those bytes before readiness, so an acknowledged receiver
	// cannot discover a capacity shortfall after the topology has committed.
	reserved := map[string][]byte{}
	staging := tx.Bucket(stagingBucket)
	err := staging.ForEach(func(sessionKey, _ []byte) error {
		session := staging.Bucket(sessionKey)
		return session.ForEach(func(zoneKey, _ []byte) error {
			ops := zoneOperations(session.Bucket(zoneKey))
			if ops == nil {
				return nil
			}
			return ops.ForEach(func(k, v []byte) error {
				prior := tx.Bucket(operationsBucket).Get(k)
				if prior == nil {
					prior = reserved[string(k)]
				}
				if prior != nil {
					if !bytes.Equal(prior, v) {
						return ErrConflict
					}
					return nil
				}
				reserved[string(k)] = v
				out.ReservedIncoming += int64(len(k)) + int64(len(v))
				return nil
			})
		})
	})
	return out, err
}

func entryDelta(bucket *bolt.Bucket, key, value []byte) int64 {
	old := bucket.Get(key)
	if old == nil {
		return int64(len(key) + len(value))
	}
	return int64(len(value) - len(old))
}

func storedDataUsage(tx *bolt.Tx) (protocol.ResourceCounters, error) {
	var used protocol.ResourceCounters
	if raw := tx.Bucket(metaBucket).Get(usageKey); raw != nil {
		if err := json.Unmarshal(raw, &used); err != nil {
			return used, err
		}
		return used, nil
	}
	return dataUsage(tx)
}

func (s *Store) CapacityUsage() (int64, protocol.ResourceCounters, error) {
	var used protocol.ResourceCounters
	err := s.db.View(func(tx *bolt.Tx) error { var err error; used, err = storedDataUsage(tx); return err })
	return s.capacity, used, err
}
func (s *Store) checkCapacity(tx *bolt.Tx) error {
	used, err := dataUsage(tx)
	if err != nil {
		return err
	}
	return s.persistCapacity(tx, used)
}

func (s *Store) persistCapacity(tx *bolt.Tx, used protocol.ResourceCounters) error {
	remaining := s.capacity
	for _, part := range []int64{used.Owned, used.Residual, used.Staging, used.ReservedIncoming} {
		if part < 0 || part > remaining {
			return ErrDataCapacity
		}
		remaining -= part
	}
	return putJSON(tx.Bucket(metaBucket), usageKey, used)
}

func (s *Store) installReceipts(tx *bolt.Tx, operation string, receipts map[string]Receipt) error {
	for _, receipt := range receipts {
		if receipt.Target != s.node {
			continue
		}
		if err := s.installStagedZone(tx, operation, receipt); err != nil {
			return err
		}
	}
	stages := tx.Bucket(stagingBucket)
	if stages.Bucket([]byte(operation)) != nil {
		return stages.DeleteBucket([]byte(operation))
	}
	return nil
}

func (s *Store) installStagedZone(tx *bolt.Tx, operation string, receipt Receipt) error {
	live := tx.Bucket(liveBucket)
	staged, err := stagedZone(tx, operation, receipt.Seal.Zone)
	if err != nil {
		return err
	}
	var header stageHeader
	if err := readJSON(staged, []byte("header"), &header); err != nil {
		return err
	}
	if header.Certified == nil || *header.Certified != receipt.Seal || header.Source != receipt.Source {
		return ErrNotReady
	}
	dest, err := zoneBucket(live, receipt.Seal.Zone)
	if err != nil {
		return err
	}
	if err := clearZoneRecords(dest); err != nil {
		return err
	}
	records := zoneRecords(dest)
	if err := zoneRecords(staged).ForEach(func(k, v []byte) error { return records.Put(k, v) }); err != nil {
		return err
	}
	ops := zoneOperations(dest)
	if err := zoneOperations(staged).ForEach(func(k, v []byte) error {
		global := tx.Bucket(operationsBucket)
		if prior := global.Get(k); prior != nil && !bytes.Equal(prior, v) {
			return ErrConflict
		}
		if err := global.Put(k, v); err != nil {
			return err
		}
		return ops.Put(k, v)
	}); err != nil {
		return err
	}
	if err := dest.Put(sequenceKey, number(receipt.Seal.Seq)); err != nil {
		return err
	}
	planning, err := buildPlanningCounters(dest, receipt.Seal.Items)
	if err != nil {
		return err
	}
	return putPlanningCounters(tx, zoneBytes(receipt.Seal.Zone), planning)
}
