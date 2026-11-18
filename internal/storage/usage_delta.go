package storage

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/zonelog"
)

// Incremental capacity accounting (REM-87). dataUsage scans every counted
// row: called after each batch of a handoff, it made a receiver pay for all
// the data it already held, a third to two thirds of its CPU during a split.
// The stored usage is exact after every commit (assertStoredUsage), so the
// usage after this update is the committed usage plus what the update's own
// rows change: O(rows changed), the same numbers as the scan.
//
// The scan counts a bucket as bbolt did: each row's last element and value,
// and each path element once. Equivalently, for the rows below a bucket:
//
//	size = Σ rows (len(last element) + len(value))
//	     + Σ paths that have a row below and are not a row (len(last element))
//
// so an update changes it only at its rows and at their ancestors.

// usageAfter is the usage once this update commits. ok is false when there
// is no stored usage to start from.
func (s *Store) usageAfter(tx *Tx) (used protocol.ResourceCounters, ok bool, err error) {
	raw, exists := committedValue(tx, meta(usageKey))
	if !exists {
		return used, false, nil
	}
	if err := json.Unmarshal(raw, &used); err != nil {
		return used, false, err
	}
	used.Owned += tx.delta // record rows
	paths := sortedKeys(tx.pending)
	for _, name := range [][]byte{liveBucket, historyBucket, operationsBucket, stagingBucket, transferBucket} {
		d := bucketDelta(tx, key(name), paths)
		if bytes.Equal(name, stagingBucket) || bytes.Equal(name, transferBucket) {
			used.Staging += d
		} else {
			used.Owned += d
		}
	}
	d, err := reservationDelta(tx, paths)
	used.ReservedIncoming += d
	return used, true, err
}

// committedValue is the value at path before this update.
func committedValue(tx *Tx, path string) ([]byte, bool) {
	r, ok, err := tx.db.Get(kvCollection, "@", path)
	if err != nil || !ok || len(r.Payload) == 0 {
		return nil, false
	}
	return r.Payload[1:], true
}

// pendingValue is the value at path after this update.
func pendingValue(tx *Tx, path string) ([]byte, bool) {
	p, err := tx.get(path)
	if err != nil || len(p) == 0 {
		return nil, false
	}
	return p[1:], true
}

// committedAny reports whether a row was below prefix before this update.
func committedAny(tx *Tx, prefix string) bool {
	found := false
	after := &zonelog.Record{Location: "@", ID: prefix[:len(prefix)-1]}
	tx.db.ScanWith(kvCollection, "@", after, func(zonelog.Record) bool { return false }, func(r zonelog.Record, _ int) bool {
		if r.ID == prefix {
			return true
		}
		found = strings.HasPrefix(r.ID, prefix)
		return false
	})
	return found
}

// lastElement is the length of the last element of path below prefix.
func lastElement(prefix, path string) int64 {
	elems := split(path[len(prefix):])
	return int64(len(elems[len(elems)-1]))
}

// ancestors are the paths of the elements of path strictly between prefix
// and path, as Tx.set finds them.
func ancestors(prefix, path string) []string {
	var out []string
	for i := len(prefix); i+1 < len(path); i++ {
		if path[i] == 0 && path[i+1] == 0 && i+2 < len(path) {
			out = append(out, path[:i+2])
		}
		if path[i] == 0 {
			i++ // a terminator or an escaped 0x00
		}
	}
	return out
}

func bucketDelta(tx *Tx, prefix string, paths []string) int64 {
	var d int64
	nodes := map[string]bool{}
	for _, p := range paths {
		if p == prefix || !strings.HasPrefix(p, prefix) {
			continue
		}
		last := lastElement(prefix, p)
		if v, ok := committedValue(tx, p); ok {
			d -= last + int64(len(v))
		}
		if v, ok := pendingValue(tx, p); ok {
			d += last + int64(len(v))
		}
		nodes[p] = true
		for _, a := range ancestors(prefix, p) {
			nodes[a] = true
		}
	}
	for a := range nodes {
		_, wasRow := committedValue(tx, a)
		_, isRow := pendingValue(tx, a)
		if !wasRow && committedAny(tx, a) {
			d -= lastElement(prefix, a)
		}
		if !isRow && tx.any(a) {
			d += lastElement(prefix, a)
		}
	}
	return d
}

// reservationDelta is what the update changes in ReservedIncoming: the
// receipts staged for a zone whose request is not yet in the node-wide
// ledger (operations), each request counted once. A request's receipt names
// its zone, so the staged copies of one request are that zone's in each
// staging session: point reads, not a scan. Conflicting copies are refused as
// the scan refuses them.
func reservationDelta(tx *Tx, paths []string) (int64, error) {
	staging, operations := key(stagingBucket), key(operationsBucket)
	type request struct{ zone []byte }
	affected := map[string]*request{}
	sessions := map[string]bool{}
	for _, p := range paths {
		switch {
		case p != staging && strings.HasPrefix(p, staging):
			elems := split(p[len(staging):])
			sessions[string(elems[0])] = true
			if len(elems) == 3 && len(elems[2]) > 0 && elems[2][0] == receiptPrefix {
				affected[string(elems[2][1:])] = &request{zone: elems[1]}
			}
		case p != operations && strings.HasPrefix(p, operations):
			elems := split(p[len(operations):])
			if len(elems) != 1 {
				continue
			}
			k := string(elems[0])
			if _, ok := affected[k]; ok {
				continue
			}
			v, ok := pendingValue(tx, p)
			if !ok {
				v, ok = committedValue(tx, p)
			}
			zone, err := receiptZone(v, ok)
			if err != nil {
				return 0, err
			}
			affected[k] = &request{zone: zone}
		}
	}
	if len(affected) == 0 {
		return 0, nil
	}
	for _, s := range stagingSessions(tx) {
		sessions[s] = true
	}
	ordered := make([]string, 0, len(sessions))
	for s := range sessions {
		ordered = append(ordered, s)
	}
	slices.Sort(ordered) // the scan meets a request's copies in session order
	var d int64
	for k, r := range affected {
		reserved := func(get func(*Tx, string) ([]byte, bool), check bool) (int64, error) {
			prior, ledger := get(tx, key(operationsBucket, []byte(k)))
			var first []byte
			for _, s := range ordered {
				v, ok := get(tx, key(stagingBucket, []byte(s), r.zone, append([]byte{receiptPrefix}, k...)))
				if !ok {
					continue
				}
				if check && (ledger && !bytes.Equal(prior, v) || first != nil && !bytes.Equal(first, v)) {
					return 0, ErrConflict
				}
				if first == nil {
					first = v
				}
			}
			if ledger || first == nil {
				return 0, nil
			}
			return int64(len(k) + len(first)), nil
		}
		before, _ := reserved(committedValue, false)
		after, err := reserved(pendingValue, true)
		if err != nil {
			return 0, err
		}
		d += after - before
	}
	return d, nil
}

// receiptZone is the staging element of the zone a ledger receipt names.
func receiptZone(raw []byte, ok bool) ([]byte, error) {
	if !ok {
		return nil, fmt.Errorf("ledger receipt changed without a value: %w", ErrConflict)
	}
	var r RequestReceipt
	if err := json.Unmarshal(raw, &r); err != nil {
		return nil, err
	}
	zone, err := protocol.NewZoneKey(r.Collection, r.Location)
	if err != nil {
		return nil, err
	}
	return zoneBytes(zone), nil
}

// stagingSessions are the sessions with a staged row after this update.
func stagingSessions(tx *Tx) []string {
	staging := key(stagingBucket)
	var out []string
	from := staging
	for {
		var next string
		_ = tx.rows(staging, from, func(path string, _ []byte) bool {
			if path == staging {
				return true
			}
			next = string(split(path[len(staging):])[0])
			return false
		})
		if next == "" {
			return out
		}
		out = append(out, next)
		session := key(stagingBucket, []byte(next))
		// Rows resume after from minus its last byte: this skips the session
		// in one seek (session ends in 00 00; 00 01 sorts after its rows).
		from = session[:len(session)-1] + "\x01\x00"
	}
}

// accountUsage keeps the stored usage exact for an update that changed
// counted rows without writing the usage itself (a freeze writing transfer
// snapshots, a region install dropping staging): the incremental count
// starts from it. Updates that write the usage (writes, capacity checks,
// ingests) are left alone. It enforces nothing, as before.
func (s *Store) accountUsage(tx *Tx) error {
	if _, written := tx.pending[meta(usageKey)]; written {
		return nil
	}
	counted := false
	for p := range tx.pending {
		if countedPath(p) {
			counted = true
			break
		}
	}
	if !counted && tx.delta == 0 {
		return nil
	}
	used, ok, err := s.usageAfter(tx)
	if err != nil || !ok {
		return err
	}
	if verifyUsage {
		scanned, err := s.dataUsage(tx)
		if err != nil {
			return err
		}
		if scanned != used {
			return fmt.Errorf("incremental usage %+v, scanned %+v", used, scanned)
		}
	}
	return tx.putJSON(meta(usageKey), used)
}

var countedPrefixes = []string{key(liveBucket), key(historyBucket), key(operationsBucket), key(stagingBucket), key(transferBucket)}

func countedPath(p string) bool {
	for _, prefix := range countedPrefixes {
		if p != prefix && strings.HasPrefix(p, prefix) {
			return true
		}
	}
	return false
}

// verifyUsage makes every capacity check also scan and compare: on in tests,
// so that every test is a differential test of the incremental count.
var verifyUsage = testing.Testing()

// usageScans counts full scans of the usage, for tests.
var usageScans atomic.Int64

// checkCapacity bounds encoded keys and values of every data allocation,
// including retry receipts, mutation logs and staging. B-tree pages and control
// metadata need additional filesystem headroom; this is not a filesystem quota.
func (s *Store) checkCapacity(tx *Tx) error {
	used, ok, err := s.usageAfter(tx)
	if err != nil {
		return err
	}
	if !ok || verifyUsage {
		scanned, err := s.dataUsage(tx)
		if err != nil {
			return err
		}
		// Every test is a differential test of the incremental count.
		if ok && scanned != used {
			return fmt.Errorf("incremental usage %+v, scanned %+v", used, scanned)
		}
		used = scanned
	}
	return s.persistCapacity(tx, used)
}
