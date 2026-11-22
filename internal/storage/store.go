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

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/zonelog"
)

var (
	ErrFrozen       = errors.New("durable owner fence is closed")
	ErrNotOwner     = errors.New("local disk does not hold writable authority")
	ErrSequence     = errors.New("noncontiguous or conflicting mutation sequence")
	ErrDataCapacity = errors.New("durable data capacity exceeded")
	// ErrTooManyMetrics: a record wider than MaxMetrics.
	ErrTooManyMetrics = errors.New("too many metrics")
	// ErrClosed: the store is closed.
	ErrClosed      = errors.New("storage: closed")
	ErrMissingData = errors.New("active owner has no durable topology; restore its data before restart")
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
	// data-usage-2 counts each row's last element and value only; the
	// former key also counted each bucket's name once, which an update could
	// only keep exact with a scan per changed node. A store with the old key
	// scans once and writes the new one.
	usageKey     = []byte("data-usage-2")
	identityKey  = []byte("identity")
	storageIDKey = []byte("storage-id")
)

// Store persists owner mutations and transfer fences in atomic Bolt
// transactions. Open uses fsynced commits; benchmark-only options may relax
// physical durability without changing transaction contents.
type Store struct {
	// background counts the work started by a call and still running after
	// it returned (CompleteCausal's collection); Close waits for it.
	background          sync.WaitGroup
	planningTotalsCache atomic.Pointer[planningTotalsSnapshot]
	causalCache         atomic.Pointer[causalSnapshot]
	causalPrevious      atomic.Pointer[causalSnapshot]
	causalFacts         atomic.Pointer[causalKnowledge]
	causalCacheMu       sync.Mutex
	path                string
	db                  *zonelog.Store
	// rowsMu orders readers against updates: a read sees a zone's sequence
	// and its rows from the same commit.
	rowsMu sync.RWMutex
	// monitoredUsage is the last usage MonitoredUsage read.
	monitoredUsage atomic.Pointer[protocol.ResourceCounters]
	// writeMu keeps updates out while a bulk ingest writes its segment;
	// readers go on until its cut.
	writeMu                                           sync.Mutex
	writeLockTiming, rowsLockTiming, validationTiming zonelog.Duration
	writes                                            *diskBatch
	locks                                             lockWatch
	node                                              string
	cluster                                           string
	capacity                                          int64
	// omitHistory keeps the live record and the retry receipt, and does not
	// append the mutation log. A later handoff cannot replay that backlog.
	omitHistory bool
	noSync      bool
	memoryBytes int
	// shadowDB isolates shadow copies from the live write/rows lock (SHADOW-1).
	// Opened lazily on first shadow call so non-replicated nodes pay zero cost.
	shadowMu sync.RWMutex
	shadowDB *zonelog.Store
	// ownedSeqs caches per-zone durable sequences owned by this disk so
	// OwnedSeqs avoids scanning all zones under rowsMu on every tick.
	ownedSeqsMu  sync.Mutex
	ownedSeqsVer causal.Digest
	ownedSeqs    map[protocol.ZoneKey]uint64
	// collections caches the catalog (collections.go): name → *Collection,
	// nil for a collection read as legacy.
	collections sync.Map
}

// Options changes physical commit scheduling, never logical transaction
// contents. NoSync is only suitable for benchmarks where power-loss durability
// is deliberately excluded. BatchWrites keeps ACK-after-commit while allowing
// concurrent applies to share one Bolt transaction and one fsync.
type Options struct {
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
	// MemoryBytes is the memory budget of the record store
	// (zonelog.Options.MemoryBytes); 0 keeps its default, 256 MB.
	MemoryBytes int
}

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
	// A store is its records directory alone. A file at path itself is a
	// store of an earlier engine (bbolt), which no release reads.
	if _, err := os.Stat(path); err == nil {
		return nil, fmt.Errorf("%s: not a zonelog store (a store is %s alone): start from an empty data directory", path, RecordsDir(path))
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	db, err := zonelog.Open(RecordsDir(path), zonelog.Options{NoSync: options.NoSync, MemoryBytes: options.MemoryBytes})
	if err != nil {
		return nil, err
	}
	s := &Store{
		db:          db,
		path:        path,
		node:        node,
		cluster:     cluster,
		capacity:    capacity,
		omitHistory: options.OmitHistory,
		noSync:      options.NoSync,
		memoryBytes: options.MemoryBytes,
	}
	// Even ungrouped mode uses the same bounded admission path. A group of
	// one with no delay preserves its one-request-per-transaction semantics.
	size, delay := 1, time.Duration(0)
	if options.BatchWrites {
		size, delay = cmp.Or(options.BatchSize, 1000), max(options.BatchDelay, 0)
	}
	s.writes = newDiskBatchWithLimits(s.update, size, delay, options.MaxPendingWrites, options.MaxPendingBytes)
	s.startLockWatch()
	err = s.update(func(tx *Tx) error {
		identity := []byte(cluster + "\x00" + node)
		if tx.value(meta(identityKey)) == nil {
			if err := tx.put(meta(storageFormatKey), storageFormat); err != nil {
				return err
			}
		} else if !bytes.Equal(tx.value(meta(storageFormatKey)), storageFormat) {
			return fmt.Errorf("unsupported storage format: explicit rebuild required")
		}

		if old := tx.value(meta(identityKey)); old != nil && !bytes.Equal(old, identity) {
			return ErrWrongCluster
		}
		if tx.value(meta(storageIDKey)) == nil {
			var id [16]byte
			if _, err := rand.Read(id[:]); err != nil {
				return err
			}
			if err := tx.put(meta(storageIDKey), []byte(hex.EncodeToString(id[:]))); err != nil {
				return err
			}
		}
		if err := tx.put(meta(identityKey), identity); err != nil {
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
	if err == nil {
		err = s.loadCollections()
	}
	if err != nil {
		s.db.Close()
		return nil, err
	}
	return s, nil
}

// view runs a read transaction: the control state and the rows of one
// commit (updates wait for it).
func (s *Store) view(fn func(*Tx) error) error {
	s.rowsMu.RLock()
	defer s.rowsMu.RUnlock()
	return fn(newTx(s.db, false))
}

// read runs fn in a read transaction and returns what it returns.
func read[T any](s *Store, fn func(*Tx) (T, error)) (T, error) {
	var out T
	err := s.view(func(tx *Tx) error {
		var err error
		out, err = fn(tx)
		return err
	})
	return out, err
}

// peek reads without waiting for an update in flight: each read sees the
// last commit, not one snapshot. Only for checks repeated under the lock.
func (s *Store) peek(fn func(*Tx) error) error {
	return fn(newTx(s.db, false))
}

// update runs a write transaction and commits what it wrote, control rows
// and record rows, as one zonelog batch: one fsync, all or nothing.
func (s *Store) update(fn func(*Tx) error) error {
	started := time.Now()
	s.locks.write.wait()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.locks.write.took()
	defer s.locks.write.released()
	s.writeLockTiming.Observe(time.Since(started))
	return s.updateLocked(fn)
}

// updateCausal is update with the causal state it reads first.
func (s *Store) updateCausal(fn func(*Tx, CausalState) error) error {
	return s.update(func(tx *Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		return fn(tx, state)
	})
}

// updateLocked is update for a caller holding writeMu (a bulk ingest).
func (s *Store) updateLocked(fn func(*Tx) error) error {
	started := time.Now()
	s.locks.rows.wait()
	s.rowsMu.Lock()
	defer s.rowsMu.Unlock()
	s.locks.rows.took()
	defer s.locks.rows.released()
	s.rowsLockTiming.Observe(time.Since(started))
	tx := newTx(s.db, true)
	started = time.Now()
	err := fn(tx)
	if err == nil {
		err = s.accountUsage(tx)
	}
	s.validationTiming.Observe(time.Since(started))
	return tx.commit(err)
}

func (s *Store) Identity() (string, error) {
	var id string
	err := s.peek(func(tx *Tx) error {
		id = storageID(tx)
		return nil
	})
	return id, err
}

// storageID is the random identity of this database file. Authority names it,
// so a node restored onto another disk cannot claim the old disk's grants.
func storageID(tx *Tx) string {
	return string(tx.value(meta(storageIDKey)))
}

func (s *Store) Close() error {
	// The collection a completed handoff started still writes: closing under
	// it raced with its last batch (found by -race, 2026-11-21).
	s.background.Wait()
	if s.writes != nil {
		s.writes.close()
	}
	s.shadowMu.Lock()
	var shadowErr error
	if s.shadowDB != nil {
		shadowErr = s.shadowDB.Close()
		s.shadowDB = nil
	}
	s.shadowMu.Unlock()
	return errors.Join(s.db.Close(), shadowErr)
}
