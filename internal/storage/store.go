package storage

import (
	"bytes"
	"cmp"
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
	rows                records
	// rowsMu orders readers against updates when rows live outside bbolt:
	// a read sees a zone's sequence and its rows from the same commit.
	rowsMu   sync.RWMutex
	lockRows bool
	// writeMu keeps updates out while a bulk ingest writes its segment;
	// readers go on until its cut.
	writeMu  sync.Mutex
	engine   string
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
	// Engine is where record rows live: EngineBbolt, in the bbolt file, or
	// EngineZonelog, in a zonelog store in the directory path+".records".
	// Empty keeps the engine of an existing store; a new store then takes
	// $INDEXUS_STORAGE_ENGINE, or bbolt. A store never changes engine.
	Engine string
}

const (
	EngineBbolt   = "bbolt"
	EngineZonelog = "zonelog"
)

var engineKey = []byte("records-engine")

// RecordsDir is the directory of a zonelog engine's rows.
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
	if options.Engine != "" && options.Engine != EngineBbolt && options.Engine != EngineZonelog {
		return nil, fmt.Errorf("unknown storage engine %q", options.Engine)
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
	s := &Store{db: db, rows: boltRows{}, node: node, cluster: cluster, capacity: capacity, omitHistory: options.OmitHistory}
	// Even ungrouped mode uses the same bounded admission path. A group of
	// one with no delay preserves its one-request-per-transaction semantics.
	size, delay := 1, time.Duration(0)
	if options.BatchWrites {
		size, delay = db.MaxBatchSize, db.MaxBatchDelay
	}
	s.writes = newDiskBatchWithLimits(s.update, size, delay, options.MaxPendingWrites, options.MaxPendingBytes)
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
		if err := s.chooseEngine(meta, options.Engine); err != nil {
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
	if err == nil && s.engine == EngineZonelog {
		var rows *zonelogRows
		if rows, err = openZonelogRows(RecordsDir(path), options.NoSync); err == nil {
			s.rows, s.lockRows = rows, true
			if err = errors.Join(s.reconcileBulk(), removeSpools(path)); err != nil {
				rows.close()
			}
		}
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

// chooseEngine records the engine of a new store and keeps the one of an
// existing store: rows written by one engine are not where the other looks.
func (s *Store) chooseEngine(meta *bolt.Bucket, want string) error {
	// Only a zonelog store says so: a bbolt file stays as it was before the
	// switch, byte for byte. A store with authority and no mark is bbolt.
	stored := string(meta.Get(engineKey))
	if stored == "" && meta.Get(causalKey) != nil {
		stored = EngineBbolt
	}
	if stored == "" {
		stored = cmp.Or(want, os.Getenv("INDEXUS_STORAGE_ENGINE"), EngineBbolt)
		if stored != EngineBbolt && stored != EngineZonelog {
			return fmt.Errorf("unknown storage engine %q", stored)
		}
	}
	if stored == EngineZonelog && meta.Get(engineKey) == nil {
		if err := meta.Put(engineKey, []byte(stored)); err != nil {
			return err
		}
	}
	if want != "" && want != stored {
		return fmt.Errorf("storage engine is %s, not %s: an explicit migration is required", stored, want)
	}
	s.engine = stored
	return nil
}

// Engine is where this store keeps its record rows.
func (s *Store) Engine() string { return s.engine }

// view runs a read transaction that sees rows and bbolt state of one commit.
func (s *Store) view(fn func(*bolt.Tx) error) error {
	if s.lockRows {
		s.rowsMu.RLock()
		defer s.rowsMu.RUnlock()
	}
	return s.db.View(fn)
}

// update runs a write transaction. Rows it buffered are made durable after
// fn returns and before bbolt commits: a crash between the two leaves rows
// that the next update of the same zone writes again (see records).
func (s *Store) update(fn func(*bolt.Tx) error) error {
	if s.lockRows {
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		s.rowsMu.Lock()
		defer s.rowsMu.Unlock()
	}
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
