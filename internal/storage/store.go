package storage

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	bolt "go.etcd.io/bbolt"
)

var (
	ErrFrozen       = errors.New("durable owner fence is closed")
	ErrNotOwner     = errors.New("local disk does not hold writable authority")
	ErrSequence     = errors.New("noncontiguous or conflicting mutation sequence")
	ErrDataCapacity = errors.New("durable data capacity exceeded")
	// ErrTooManyMetrics: a record wider than MaxMetrics.
	ErrTooManyMetrics = errors.New("too many metrics")
	ErrMissingData    = errors.New("active owner has no durable topology; restore its data before restart")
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
	identityKey    = []byte("identity")
	storageIDKey   = []byte("storage-id")
)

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
	rows                *zonelogRows
	// rowsMu orders readers against updates: a read sees a zone's sequence
	// and its rows from the same commit.
	rowsMu sync.RWMutex
	// writeMu keeps updates out while a bulk ingest writes its segment;
	// readers go on until its cut.
	writeMu  sync.Mutex
	writes   *diskBatch
	node     string
	cluster  string
	capacity int64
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

// engineKey marks a store whose rows are in zonelog. A store with authority
// and no mark keeps its rows in the bbolt file: the layout before zonelog,
// which only ExportOfflineRecords still reads.
var (
	engineKey     = []byte("records-engine")
	engineZonelog = []byte("zonelog")
	ErrOldEngine  = errors.New("records are in the bbolt file (before zonelog): export them with localdata -export and import them into a new node")
)

// RecordsDir is the directory of a store's rows.
func RecordsDir(path string) string { return path + ".records" }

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
	s.writes = newDiskBatchWithLimits(s.update, size, delay, options.MaxPendingWrites, options.MaxPendingBytes)
	err = db.View(func(tx *bolt.Tx) error {
		if meta := tx.Bucket(metaBucket); meta != nil && meta.Get(engineKey) == nil && meta.Get(causalKey) != nil {
			return ErrOldEngine
		}
		return nil
	})
	if err == nil {
		s.rows, err = openZonelogRows(RecordsDir(path), options.NoSync)
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	err = s.update(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{liveBucket, historyBucket, operationsBucket, stagingBucket, metaBucket, transferBucket} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return err
			}
		}
		meta := tx.Bucket(metaBucket)
		identity := []byte(cluster + "\x00" + node)
		if meta.Get(identityKey) == nil {
			if err := meta.Put(storageFormatKey, storageFormat); err != nil {
				return err
			}
		} else if !bytes.Equal(meta.Get(storageFormatKey), storageFormat) {
			return fmt.Errorf("unsupported storage format: explicit rebuild required")
		}

		if old := meta.Get(identityKey); old != nil && !bytes.Equal(old, identity) {
			return ErrWrongCluster
		}
		if meta.Get(storageIDKey) == nil {
			var id [16]byte
			if _, err := rand.Read(id[:]); err != nil {
				return err
			}
			if err := meta.Put(storageIDKey, []byte(hex.EncodeToString(id[:]))); err != nil {
				return err
			}
		}
		if err := meta.Put(identityKey, identity); err != nil {
			return err
		}
		if err := meta.Put(engineKey, engineZonelog); err != nil {
			return err
		}

		// Usage is committed atomically with every mutation and transfer.
		// A restart must not walk every bucket and fault the whole file into
		// RAM merely to recompute the same durable counters.
		used, err := s.storedDataUsage(tx)
		if err != nil {
			return err
		}
		return s.persistCapacity(tx, used)
	})
	if err == nil {
		err = s.reconcileBulk()
	}
	if err != nil {
		s.rows.close()
		db.Close()
		return nil, err
	}
	return s, nil
}

// view runs a read transaction that sees rows and bbolt state of one commit.
func (s *Store) view(fn func(*bolt.Tx) error) error {
	s.rowsMu.RLock()
	defer s.rowsMu.RUnlock()
	return s.db.View(fn)
}

// update runs a write transaction. Rows it buffered are made durable after
// fn returns and before bbolt commits: a crash between the two leaves rows
// that the next update of the same zone writes again (see records).
func (s *Store) update(fn func(*bolt.Tx) error) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.rowsMu.Lock()
	defer s.rowsMu.Unlock()
	return s.db.Update(func(tx *bolt.Tx) error {
		return s.rows.done(tx, fn(tx))
	})
}

func (s *Store) Identity() (string, error) {
	var id string
	err := s.view(func(tx *bolt.Tx) error {
		id = storageID(tx)
		return nil
	})
	return id, err
}

// storageID is the random identity of this database file. Authority names it,
// so a node restored onto another disk cannot claim the old disk's grants.
func storageID(tx *bolt.Tx) string {
	return string(tx.Bucket(metaBucket).Get(storageIDKey))
}

func (s *Store) Close() error {
	if s.writes != nil {
		s.writes.close()
	}
	return errors.Join(s.rows.close(), s.db.Close())
}
