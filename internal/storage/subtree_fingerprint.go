package storage

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash"
	"math"
	"sync"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
	"github.com/indexus/go-indexus-core/internal/zonelog"
)

// The v1 leaf preimage starts with "indexus/subtree-row/v1" plus NUL, then
// collection, location, document ID, normalized float64 weight, metric count,
// metric float64 values, one binary-encoding byte, and the stored JSON payload
// (a JSON base64 string for binary documents). Strings and payloads have an
// unsigned 64-bit byte length prefix. Integers and IEEE-754 bits are big-endian.
// These are physical local live rows and can include ceded copies.
//
// Sum adds SHA-256 leaves as big-endian integers modulo 2^256. Count is the
// number of visible local documents. Only disjoint contributions can be added.
// Fingerprint binds this sum to its store incarnation, authority and scope.
// Guard also detects ABA across an intervening write. Empty strings mean unknown.
type SubtreeFingerprint struct {
	Fingerprint, Guard string
	Sum                [32]byte
	Count              uint64
}

type fingerprintEntry struct {
	seq    uint64
	result SubtreeFingerprint
}
type fingerprintCache struct {
	mu          sync.Mutex
	incarnation [32]byte
	entries     map[tree.ZoneKey]fingerprintEntry
}

func appendFingerprintField(buf, field []byte) []byte {
	return append(binary.BigEndian.AppendUint64(buf, uint64(len(field))), field...)
}

type fingerprintRows struct {
	SubtreeFingerprint
	hash    hash.Hash
	scratch []byte
}

func newFingerprintRows() fingerprintRows {
	return fingerprintRows{hash: sha256.New()}
}

func (f *fingerprintRows) addRow(row Record) {
	header := append(f.scratch[:0], "indexus/subtree-row/v1\x00"...)
	for _, v := range []string{row.Collection, row.Location, row.ID} {
		header = appendFingerprintField(header, []byte(v))
	}
	header = binary.BigEndian.AppendUint64(header, math.Float64bits(WeightOf(row.Weight)))
	header = binary.BigEndian.AppendUint64(header, uint64(len(row.Metrics)))
	for _, v := range row.Metrics {
		header = binary.BigEndian.AppendUint64(header, math.Float64bits(v))
	}
	flag := byte(0)
	if row.Binary {
		flag = 1
	}
	header = binary.BigEndian.AppendUint64(append(header, flag), uint64(len(row.Payload)))
	f.hash.Reset()
	f.hash.Write(header)
	f.hash.Write(row.Payload)
	sum := f.hash.Sum(header[:0])
	f.scratch = sum
	var carry uint16
	for i := len(sum) - 1; i >= 0; i-- {
		carry += uint16(f.Sum[i]) + uint16(sum[i])
		f.Sum[i] = byte(carry)
		carry >>= 8
	}
	f.Count++
}

func (f *fingerprintRows) addLogRow(z zonelog.Record) error {
	if z.Binary && !z.Opaque && len(z.Payload) == 0 {
		z.Payload = []byte{}
	}
	row, err := decodeLog(z)
	if err == nil && !row.Deleted {
		f.addRow(row)
	}
	return err
}

func (f *fingerprintRows) finish(nonce [32]byte, zone tree.ZoneKey, version []byte, seq uint64) SubtreeFingerprint {
	buf := append(f.scratch[:0], "indexus/subtree-local/v1\x00"...)
	buf = append(buf, nonce[:]...)
	buf = appendFingerprintField(buf, []byte(zone.Collection))
	buf = appendFingerprintField(buf, []byte(zone.Location))
	buf = appendFingerprintField(buf, version)
	buf = append(buf, f.Sum[:]...)
	digest := sha256.Sum256(binary.BigEndian.AppendUint64(buf, f.Count))
	guard := sha256.Sum256(binary.BigEndian.AppendUint64(append(buf[:0], nonce[:]...), seq))
	f.Fingerprint = hex.EncodeToString(digest[:])
	f.Guard = hex.EncodeToString(guard[:])
	return f.SubtreeFingerprint
}

func (c *fingerprintCache) lookup(zone tree.ZoneKey, seq uint64) (fingerprintEntry, [32]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		rand.Read(c.incarnation[:])
		c.entries = make(map[tree.ZoneKey]fingerprintEntry)
	}
	e, ok := c.entries[zone]
	return e, c.incarnation, ok && e.seq == seq
}

func (c *fingerprintCache) remember(zone tree.ZoneKey, e fingerprintEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if prev, ok := c.entries[zone]; ok && prev.seq > e.seq {
		return
	}
	if len(c.entries) >= 256 {
		clear(c.entries)
	}
	c.entries[zone] = e
}

// LocalSubtreeFingerprint can decline when the bounded scan is inconclusive
// or ownership of the observed prefix is moving. A cached result is usable
// only at the committed disk sequence of its original local snapshot.
func (s *Store) LocalSubtreeFingerprint(ctx context.Context, collection, location string) (SubtreeFingerprint, error) {
	var result SubtreeFingerprint
	if err := ctx.Err(); err != nil {
		return result, err
	}
	zone, err := tree.NewZoneKey(collection, location)
	if err != nil {
		return result, err
	}
	if zone.Location != location || zone.Collection != collection {
		return result, errors.New("noncanonical fingerprint scope")
	}
	entry, nonce, ok := s.fingerprints.lookup(zone, s.db.Seq())
	if ok {
		return entry.result, ctx.Err()
	}
	sn, ok := s.db.ContentSnapshot()
	if !ok {
		return result, ctx.Err()
	}
	defer sn.Close()
	err = s.transaction(sn, false).run(func(tx *Tx) error {
		c, e := s.causalSnapshot(tx)
		if e != nil {
			return e
		}
		if err := s.allowFingerprint(tx, c, zone); err != nil {
			return err
		}
		rows := newFingerprintRows()
		if err := sn.ScanContent(ctx, collection, location, 32768, 8<<20, rows.addLogRow); err != nil {
			return err
		}
		result = rows.finish(nonce, zone, c.version, sn.Seq())
		return ctx.Err()
	})
	if errors.Is(err, zonelog.ErrContentScanLimit) {
		return SubtreeFingerprint{}, nil
	}
	if err != nil {
		return SubtreeFingerprint{}, err
	}
	s.fingerprints.remember(zone, fingerprintEntry{sn.Seq(), result})
	return result, nil
}

func (s *Store) allowFingerprint(tx *Tx, c *causalSnapshot, zone tree.ZoneKey) error {
	if c.state.Moving != nil || coldBusy(tx) {
		return zonelog.ErrContentScanLimit
	}
	if !pendingFingerprintTransfer(c.state, zone) {
		return nil
	}
	// At maximum depth the scan covers one canonical zone, which may
	// already have its own installed right while the region still moves.
	if len(zone.Location) != tree.Width {
		return zonelog.ErrContentScanLimit
	}
	err := s.writableIn(tx, c, zone)
	if errors.Is(err, ErrNotOwner) || errors.Is(err, ErrFrozen) {
		return zonelog.ErrContentScanLimit
	}
	return err
}

// A cession can affect any zone in its XOR region, including empty zones.
// The prefix envelope conservatively includes all collections.
func pendingFingerprintTransfer(state CausalState, zone tree.ZoneKey) bool {
	if len(state.Transfers) == 0 {
		return false
	}
	prefix := tree.PrefixRegion(zone)
	for _, transfer := range state.Transfers {
		if transfer.Phase == causal.TransferInstalled {
			continue
		}
		if _, overlaps := prefix.Intersect(transfer.Cession.Region); overlaps {
			return true
		}
	}
	return false
}
