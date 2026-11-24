package storage

import (
	"encoding/json"
	"github.com/indexus/go-indexus-core/internal/tree"
	"strings"

	"github.com/indexus/go-indexus-core/internal/causal"
)

const (
	fallbackPrefix     = "fallback:"
	fallbackMetaPrefix = "fallback-meta:"
	fallbackCounterKey = "fallback-counter"
	fallbackVerKey     = "ver"
)

// FallbackEntry is one write accepted by a replica while the zone's owner was
// unreachable (convergent-replication.md §4-5).
type FallbackEntry struct {
	RequestID      string
	Record         Record
	DotIncarnation string
	DotCounter     uint64
	Ver            uint64
	Digest         [32]byte
}

type fallbackWinner struct {
	Ver            uint64
	DotIncarnation string
	DotCounter     uint64
	AppliedSeq     uint64
}

func fallbackSession(z tree.ZoneKey) string { return fallbackPrefix + sealKey(z) }

func fallbackTable(z tree.ZoneKey) zoneTable { return zoneTable(stagingRows(fallbackSession(z))) }

func fallbackMetaTable(z tree.ZoneKey) zoneTable {
	return zoneTable(stagingRows(fallbackMetaPrefix + sealKey(z)))
}

func isFallback(session string) bool {
	return strings.HasPrefix(session, fallbackPrefix) || strings.HasPrefix(session, fallbackMetaPrefix)
}

// ApplyFallback durably records a partition fallback write on a non-owner
// replica. It is idempotent by requestID, enforces maxFallbackBytes when > 0,
// and never makes the row visible to live reads, inventories, or summaries.
func (s *Store) ApplyFallback(requestID string, r Record, baseSeq uint64, maxFallbackBytes int64) (FallbackEntry, error) {
	if requestID == "" {
		return FallbackEntry{}, ErrConflict
	}
	z, err := recordZone(r)
	if err != nil {
		return FallbackEntry{}, err
	}
	id, err := s.Identity()
	if err != nil {
		return FallbackEntry{}, err
	}
	var entry FallbackEntry
	// s.update, not updateCausal: a client write is not a transfer step
	// (LastTransferStep).
	err = s.update(func(tx *Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		if receiverClosed(tx, state) {
			return ErrNotReady
		}
		replica, err := state.Replica()
		if err != nil {
			return err
		}
		holder, _, err := zoneHolder(tx, state, replica, z)
		if err != nil {
			return err
		}
		if holder.VNode == s.node {
			return ErrConflict
		}
		t := fallbackTable(z)
		if raw := t.get(tx, receiptPrefix, []byte(requestID)); raw != nil {
			return json.Unmarshal(raw, &entry)
		}
		if maxFallbackBytes > 0 {
			var used int64
			if err := tx.each(string(t), "", func(_ string, v []byte) bool {
				used += int64(len(v))
				return used < maxFallbackBytes
			}); err != nil {
				return err
			}
			if used >= maxFallbackBytes {
				return ErrDataCapacity
			}
		}
		counter := tx.number8(meta([]byte(fallbackCounterKey))) + 1
		if err := tx.put(meta([]byte(fallbackCounterKey)), number(counter)); err != nil {
			return err
		}
		ver := max(baseSeq, tx.number8(t.row([]byte(fallbackVerKey)))) + 1
		if err := tx.put(t.row([]byte(fallbackVerKey)), number(ver)); err != nil {
			return err
		}
		entry = FallbackEntry{
			RequestID:      requestID,
			Record:         r,
			DotIncarnation: id,
			DotCounter:     counter,
			Ver:            ver,
			Digest:         digest(r),
		}
		if err := t.putJSON(tx, recordPrefix, []byte(r.ID), entry); err != nil {
			return err
		}
		if err := t.putJSON(tx, receiptPrefix, []byte(requestID), entry); err != nil {
			return err
		}
		return tx.put(stagingRows(fallbackSession(z)), nil)
	})
	return entry, err
}

// FallbackZones returns every zone that currently has a pending fallback
// session on this disk.
func (s *Store) FallbackZones() ([]tree.ZoneKey, error) {
	var out []tree.ZoneKey
	err := s.view(func(tx *Tx) error {
		for _, session := range stagingSessions(tx) {
			if !strings.HasPrefix(session, fallbackPrefix) {
				continue
			}
			col, loc, ok := strings.Cut(strings.TrimPrefix(session, fallbackPrefix), "\x00")
			if !ok {
				continue
			}
			z, err := tree.NewZoneKey(col, loc)
			if err != nil {
				continue
			}
			out = append(out, z)
		}
		return nil
	})
	return out, err
}

// FallbackEntries returns all pending fallback writes for z in deterministic key order.
func (s *Store) FallbackEntries(z tree.ZoneKey) ([]FallbackEntry, error) {
	t := fallbackTable(z)
	var out []FallbackEntry
	err := s.view(func(tx *Tx) error {
		return t.each(tx, recordPrefix, "", func(_, raw []byte) error {
			var e FallbackEntry
			if err := json.Unmarshal(raw, &e); err != nil {
				return err
			}
			out = append(out, e)
			return nil
		})
	})
	return out, err
}

// DegradedRead returns a record from the replica's fallback log (if written
// during a partition) or else from owner's shadow copy of z. It never reads
// authoritative live data, and returns ok=false when the winning record is
// absent or deleted (SHADOW-1, READ-1 degraded path).
func (s *Store) DegradedRead(owner causal.Holder, z tree.ZoneKey, id string) (Record, bool, error) {
	txName, err := s.validShadowOwner(owner)
	if err != nil {
		return Record{}, false, err
	}
	var out Record
	var ok, foundFallback bool
	err = s.view(func(tx *Tx) error {
		if raw := fallbackTable(z).get(tx, recordPrefix, []byte(id)); raw != nil {
			var e FallbackEntry
			if err := json.Unmarshal(raw, &e); err != nil {
				return err
			}
			foundFallback = true
			if !e.Record.Deleted {
				out, ok = e.Record, true
			}
		}
		return nil
	})
	if err != nil || foundFallback {
		return out, ok, err
	}
	err = s.shadowView(func(tx *Tx) error {
		t, header, err := stagedZone(tx, txName, z)
		if err == ErrNotReady {
			return nil
		}
		if err != nil {
			return err
		}
		if header.Source != owner.Storage {
			return nil
		}
		if raw := t.get(tx, recordPrefix, []byte(id)); raw != nil {
			var r Record
			if err := json.Unmarshal(raw, &r); err != nil {
				return err
			}
			if !r.Deleted {
				out, ok = r, true
			}
		}
		return nil
	})
	return out, ok, err
}

// AckFallback removes fallback entries confirmed by the zone's owner.
func (s *Store) AckFallback(z tree.ZoneKey, requestIDs []string) error {
	if len(requestIDs) == 0 {
		return nil
	}
	t := fallbackTable(z)
	want := make(map[string]struct{}, len(requestIDs))
	for _, id := range requestIDs {
		want[id] = struct{}{}
	}
	return s.update(func(tx *Tx) error {
		var recordKeys [][]byte
		if err := t.each(tx, recordPrefix, "", func(k, raw []byte) error {
			var e FallbackEntry
			if json.Unmarshal(raw, &e) == nil {
				if _, ok := want[e.RequestID]; ok {
					recordKeys = append(recordKeys, append([]byte(nil), k...))
				}
			}
			return nil
		}); err != nil {
			return err
		}
		for _, k := range recordKeys {
			if err := tx.del(t.entry(recordPrefix, k)); err != nil {
				return err
			}
		}
		for _, id := range requestIDs {
			if err := tx.del(t.entry(receiptPrefix, []byte(id))); err != nil {
				return err
			}
		}
		var hasPending bool
		if err := t.each(tx, recordPrefix, "", func(_, _ []byte) error {
			hasPending = true
			return nil
		}); err != nil {
			return err
		}
		if !hasPending {
			if err := t.each(tx, receiptPrefix, "", func(_, _ []byte) error {
				hasPending = true
				return nil
			}); err != nil {
				return err
			}
		}
		if !hasPending {
			return tx.drop(stagingRows(fallbackSession(z)))
		}
		return nil
	})
}

func historyRecordSeqs(tx *Tx, z tree.ZoneKey) map[string]uint64 {
	seqs := map[string]uint64{}
	log := key(historyBucket, zoneBytes(z))
	_ = tx.each(log, "", func(_ string, raw []byte) bool {
		var m Mutation
		if json.Unmarshal(raw, &m) == nil && m.Seq > seqs[m.Record.ID] {
			seqs[m.Record.ID] = m.Seq
		}
		return true
	})
	return seqs
}

// MergeFallback repairs a zone on its owner by applying winning fallback
// entries through the normal authoritative write path in one transaction.
func (s *Store) MergeFallback(z tree.ZoneKey, entries []FallbackEntry, wins func(a, b FallbackEntry) bool) (int, error) {
	if len(entries) == 0 {
		return 0, nil
	}
	applied := 0
	err := s.update(func(tx *Tx) error {
		if err := s.causalWritable(tx, z); err != nil {
			return err
		}
		live := map[string]Record{}
		rows, err := rowsOf(tx, z, true)
		if err != nil {
			return err
		}
		for _, row := range rows {
			if row.record != nil {
				live[row.record.ID] = *row.record
			}
		}
		meta := fallbackMetaTable(z)
		zoneSeq := liveZone(z).seq(tx)
		var histSeqs map[string]uint64
		for _, entry := range entries {
			w, err := newWriteRequest(entry.RequestID, entry.Record)
			if err != nil {
				return err
			}
			if w.zone != z {
				return ErrConflict
			}
			var out writeOutcome
			if cur, exists := live[entry.Record.ID]; exists && wins != nil {
				if histSeqs == nil {
					histSeqs = historyRecordSeqs(tx, z)
				}
				curSeq := histSeqs[entry.Record.ID]
				if curSeq == 0 {
					curSeq = zoneSeq
				}
				curEntry := FallbackEntry{Record: cur, Ver: curSeq, Digest: digest(cur)}
				if raw := meta.get(tx, recordPrefix, []byte(entry.Record.ID)); raw != nil {
					var prev fallbackWinner
					if json.Unmarshal(raw, &prev) == nil && curSeq <= prev.AppliedSeq {
						curEntry.Ver = prev.Ver
						curEntry.DotIncarnation = prev.DotIncarnation
						curEntry.DotCounter = prev.DotCounter
					} else if prev.Ver > curEntry.Ver {
						curEntry.Ver = prev.Ver
					}
				}
				if !wins(entry, curEntry) {
					continue
				}
			}
			if err := s.applyWrite(tx, w, &out); err != nil {
				return err
			}
			if out.refuse != nil {
				return out.refuse
			}
			if out.applied {
				applied++
				live[entry.Record.ID] = entry.Record
				winner := fallbackWinner{
					Ver:            entry.Ver,
					DotIncarnation: entry.DotIncarnation,
					DotCounter:     entry.DotCounter,
					AppliedSeq:     out.result.Seq,
				}
				if err := meta.putJSON(tx, recordPrefix, []byte(entry.Record.ID), winner); err != nil {
					return err
				}
				if histSeqs != nil {
					histSeqs[entry.Record.ID] = out.result.Seq
				}
			}
		}
		return nil
	})
	return applied, err
}
