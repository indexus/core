package storage

import (
	"encoding/binary"
	"encoding/json"
	"errors"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// Per-zone transfer states under their own keys (XFER-KEYS-1,
// docs/protocol/transfer-state-keys.md). One row per (operation, zone), so a
// batch of a split reads and writes its own zones only. The states lived in
// the control document, one entry per zone of the operation, re-encoded,
// hashed and cloned by every freeze and emit: a 60 000-zone split spent 83 %
// of its time there (docs/benchmarks/elasticity.md, 2026-11-18 evening).
//
// The rows also replace the warm discovery journal: a zone born during a warm
// transfer gets its row, with no flag set, in the transaction of its first
// write (noteMigrationZone).
//
// A control document written before this change still carries its states
// (LegacyZones) and maybe journal rows: both are read as they are, and moved
// to rows by the next write of the document (moveLegacyZoneStates).
var (
	zoneStatesBucket   = []byte("zone-states")
	zoneStateVerBucket = []byte("zone-state-ver")
)

const closurePageZones = 512

var errZoneStatesChanged = errors.New("zone states changed during paged scan")

func zoneStatesRows(operation string) string {
	return key(metaBucket, zoneStatesBucket, []byte(operation))
}

func zoneStateVerPath(operation string) string {
	return key(metaBucket, zoneStateVerBucket, []byte(operation))
}

func zoneStatesVersion(tx *Tx, operation string) uint64 {
	raw := tx.value(zoneStateVerPath(operation))
	if len(raw) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(raw)
}

func zoneStatePath(operation string, z protocol.ZoneKey) string {
	return zoneStatesRows(operation) + element(zoneBytes(z))
}

// zoneStateOf is the state of z in operation. With tx nil (no transfer can
// be in progress) only the legacy document is read.
func zoneStateOf(tx *Tx, state CausalState, operation string, z protocol.ZoneKey) (ZoneState, bool, error) {
	if tx != nil {
		if raw := tx.value(zoneStatePath(operation, z)); raw != nil {
			var st ZoneState
			err := json.Unmarshal(raw, &st)
			return st, err == nil, err
		}
	}
	st, ok := state.Transfers[operation].LegacyZones[sealKey(z)]
	return st, ok, nil
}

func putZoneState(tx *Tx, operation string, st ZoneState) error {
	raw, err := json.Marshal(st)
	if err != nil {
		return err
	}
	if err := tx.put(zoneStatePath(operation, st.Zone), raw); err != nil {
		return err
	}
	return tx.put(zoneStateVerPath(operation), number(zoneStatesVersion(tx, operation)+1))
}

// eachZoneStatePaged scans operation's ZoneState rows in bounded read-lock
// pages so concurrent writers on this store never stall behind an O(zones)
// lock hold. It returns the version observed across every page, or
// errZoneStatesChanged if any ZoneState row changed between pages.
func (s *Store) eachZoneStatePaged(operation string, visit func(tx *Tx, state CausalState, st ZoneState) (bool, error)) (uint64, error) {
	prefix := zoneStatesRows(operation)
	from := ""
	var ver uint64
	first := true
	for {
		var stopped bool
		count := 0
		err := s.view(func(tx *Tx) error {
			cached, err := s.causalSnapshot(tx)
			if err != nil {
				return err
			}
			cur := zoneStatesVersion(tx, operation)
			if first {
				ver = cur
				first = false
			} else if cur != ver {
				return errZoneStatesChanged
			}
			var failed error
			err = tx.each(prefix, from, func(path string, raw []byte) bool {
				if path == from {
					return true
				}
				var st ZoneState
				if failed = json.Unmarshal(raw, &st); failed != nil {
					return false
				}
				from = path
				count++
				keep, err := visit(tx, cached.state, st)
				if err != nil {
					failed = err
					return false
				}
				if !keep {
					stopped = true
					return false
				}
				return count < closurePageZones
			})
			if err = errors.Join(err, failed); err != nil || stopped || count == closurePageZones {
				return err
			}
			for _, st := range cached.state.Transfers[operation].LegacyZones {
				if tx.value(zoneStatePath(operation, st.Zone)) != nil {
					continue
				}
				keep, err := visit(tx, cached.state, st)
				if err != nil {
					return err
				}
				if !keep {
					stopped = true
					return nil
				}
			}
			return nil
		})
		if err != nil || stopped || count < closurePageZones {
			return ver, err
		}
	}
}

// eachZoneState visits the states of operation until visit returns false.
func eachZoneState(tx *Tx, state CausalState, operation string, visit func(ZoneState) bool) error {
	return eachZoneStateBelow(tx, state, operation, zoneStatesRows(operation), visit)
}

func eachZoneStateBelow(tx *Tx, state CausalState, operation, prefix string, visit func(ZoneState) bool) error {
	var failed error
	stopped := false
	err := tx.each(prefix, "", func(_ string, raw []byte) bool {
		var st ZoneState
		if failed = json.Unmarshal(raw, &st); failed != nil {
			return false
		}
		stopped = !visit(st)
		return !stopped
	})
	if err = errors.Join(err, failed); err != nil || stopped {
		return err
	}
	for _, st := range state.Transfers[operation].LegacyZones {
		if !hasPrefix(zoneStatePath(operation, st.Zone), prefix) || tx.value(zoneStatePath(operation, st.Zone)) != nil {
			continue // outside prefix, or already a row
		}
		if !visit(st) {
			return nil
		}
	}
	return nil
}

func hasPrefix(s, prefix string) bool { return len(s) >= len(prefix) && s[:len(prefix)] == prefix }

// zoneReady answers ZONE-2 for parent: every zone of the operation below it
// has flipped. Below is IsAncestorOf (tree.Covers): a strict prefix of the
// location, and for a root location every other location of the collection.
// The scan reads parent's subtree only: a leaf reads its own row.
func zoneReady(tx *Tx, state CausalState, operation string, parent protocol.ZoneKey) (bool, error) {
	below := parent.Collection + "\x00"
	if !isRootLocation(parent.Location) {
		below += parent.Location
	}
	ready := true
	err := eachZoneStateBelow(tx, state, operation, zoneStatesRows(operation)+escape([]byte(below)), func(st ZoneState) bool {
		if st.Zone.Collection == parent.Collection && st.Zone.Location != parent.Location && !st.Transferred {
			ready = false
		}
		return ready
	})
	return ready, err
}

// mergeZoneFlags folds b into a. A flag, once set, stays set.
func mergeZoneFlags(a, b ZoneState) ZoneState {
	if b.Zone.Collection != "" && b.Zone.Location != "" {
		a.Zone = b.Zone
	}
	a.Frozen = a.Frozen || b.Frozen
	a.Sealed = a.Sealed || b.Sealed
	a.Transferred = a.Transferred || b.Transferred
	a.Installed = a.Installed || b.Installed
	a.Acked = a.Acked || b.Acked
	return a
}

// zonesFrozen is whether some zone of t is frozen.
func zonesFrozen(t CausalTransfer) bool {
	if t.ZonesFrozen {
		return true
	}
	for _, st := range t.LegacyZones {
		if st.Frozen {
			return true
		}
	}
	return false
}

// compactZoneRows drops the per-zone rows of an installed operation, its
// zone states and ZoneTransfers, in batches: they override nothing once its
// region certificate is installed (zoneHolder, writableIn). An idle store
// reads, and does not write.
// compactBatchZones bounds the deletes of one compaction transaction: it
// holds the rows lock, which readers and writers wait for.
const compactBatchZones = 256

func (s *Store) compactZoneRows(operation string) error {
	// Each batch is read under the shared lock, from where the last one
	// stopped; only its deletes take the exclusive lock. On AWS (2026-11-20)
	// every batch read from the start under the exclusive lock, through the
	// deleted rows of the batches before it: a node installing a large
	// region stopped every read and write for 10 to 28 s.
	from := ""
	for {
		// Every row this batch deletes is read here, under the shared lock:
		// the zone states and the ZoneTransfers that exist. The update then
		// deletes them without reading them again (tx.del looks each one up,
		// under the exclusive lock).
		var states, rows []string
		if err := s.view(func(tx *Tx) error {
			var failed error
			err := tx.each(zoneStatesRows(operation), from, func(path string, raw []byte) bool {
				if path == from {
					return true
				}
				states = append(states, path)
				var st ZoneState
				if json.Unmarshal(raw, &st) == nil {
					transfer := zoneTransferPath(st.Zone, operation)
					if p, err := tx.get(transfer); err != nil {
						failed = err
						return false
					} else if p != nil {
						rows = append(rows, transfer)
					}
				}
				return len(states) < compactBatchZones
			})
			if err == nil && failed == nil && len(states) < compactBatchZones && tx.value(zoneStateVerPath(operation)) != nil {
				rows = append(rows, zoneStateVerPath(operation))
			}
			return errors.Join(err, failed)
		}); err != nil || len(states) == 0 && len(rows) == 0 {
			return err
		}
		if len(states) > 0 {
			from = states[len(states)-1]
			rows = append(rows, states...)
		}
		if err := s.updateCausal(func(tx *Tx, state CausalState) error {
			if tr, ok := state.Transfers[operation]; ok && !tr.Installed {
				return ErrNotReady
			}
			for _, path := range rows {
				if err := tx.set(path, nil); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
}

// migrationZonesBucket is the warm discovery journal of earlier builds, read
// only to move its zones to rows.
var migrationZonesBucket = []byte("causal-migration-zones")

func migrationRows(operation string) string { return key(migrationZonesBucket, []byte(operation)) }

// moveLegacyZoneStates moves the states a document written before
// XFER-KEYS-1 holds, and its journal, to rows, merging with any row already
// there. It runs in every write of the document and costs one lookup per
// transfer once nothing is left to move.
func moveLegacyZoneStates(tx *Tx, state *CausalState) error {
	// state.Transfers is shared with the cached snapshot that writes read
	// without the rows lock (peek): rewriting an entry there, even to the
	// same value, raced with them (go test -race, 2026-11-20) and can crash a
	// map read. Only a transfer that has legacy zones changes, and it is
	// written to a copy of the map.
	copied := false
	for op, t := range state.Transfers {
		if len(t.LegacyZones) > 0 && !copied {
			transfers := make(map[string]CausalTransfer, len(state.Transfers))
			for k, v := range state.Transfers {
				transfers[k] = v
			}
			state.Transfers, copied = transfers, true
		}
		for _, st := range t.LegacyZones {
			row, _, err := zoneStateOf(tx, CausalState{}, op, st.Zone)
			if err != nil {
				return err
			}
			if err := putZoneState(tx, op, mergeZoneFlags(row, st)); err != nil {
				return err
			}
			t.ZonesFrozen = t.ZonesFrozen || st.Frozen
		}
		if len(t.LegacyZones) > 0 {
			t.LegacyZones = nil
			state.Transfers[op] = t
		}
		if !tx.any(migrationRows(op)) {
			continue
		}
		journal := migrationRows(op)
		var zones []protocol.ZoneKey
		var failed error
		err := tx.each(journal, "", func(path string, _ []byte) bool {
			var zone protocol.ZoneKey
			if zone, failed = zoneFromBytes(unescape(path[len(journal):])); failed != nil {
				return false
			}
			zones = append(zones, zone)
			return true
		})
		if err = errors.Join(err, failed); err != nil {
			return err
		}
		for _, zone := range zones {
			if tx.value(zoneStatePath(op, zone)) == nil {
				if err := putZoneState(tx, op, ZoneState{Zone: zone}); err != nil {
					return err
				}
			}
		}
		if err := tx.drop(journal); err != nil {
			return err
		}
	}
	return nil
}

// AckZoneInstalls records on the source that the receiver acknowledged the
// install of zones: one row per zone, nothing else.
func (s *Store) AckZoneInstalls(operation string, zones []protocol.ZoneKey) error {
	return s.updateCausal(func(tx *Tx, state CausalState) error {
		for _, z := range zones {
			st, ok, err := zoneStateOf(tx, state, operation, z)
			if err != nil || !ok || !st.Transferred {
				return errors.Join(err, ErrNotReady)
			}
			if !st.Acked {
				st.Acked = true
				if err := putZoneState(tx, operation, st); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// TransferZones are the zone states of operation on this disk.
func (s *Store) TransferZones(operation string) ([]ZoneState, error) {
	return read(s, func(tx *Tx) ([]ZoneState, error) {
		state, err := readCausal(tx)
		if err != nil {
			return nil, err
		}
		var out []ZoneState
		err = eachZoneState(tx, state, operation, func(st ZoneState) bool { out = append(out, st); return true })
		return out, err
	})
}

// InstalledZones are the zones this disk installed in transfers whose region
// install is still to come.
func (s *Store) InstalledZones() ([]protocol.ZoneKey, error) {
	return read(s, func(tx *Tx) ([]protocol.ZoneKey, error) {
		state, err := readCausal(tx)
		if err != nil {
			return nil, err
		}
		var out []protocol.ZoneKey
		for op := range state.Transfers {
			if err := eachZoneState(tx, state, op, func(st ZoneState) bool {
				if st.Installed {
					out = append(out, st.Zone)
				}
				return true
			}); err != nil {
				return nil, err
			}
		}
		return out, nil
	})
}

// receivedRegionDigestPaged computes the region digest a receiver holds for
// operation in bounded read-lock pages, hashing outside any store lock, and
// returns the ZoneStates version observed across every page.
func (s *Store) receivedRegionDigestPaged(operation string, snaps []Snapshot) (causal.Digest, uint64, error) {
	seals, err := sealsOf(snaps)
	if err != nil {
		return causal.Digest{}, 0, err
	}
	sent := make(map[string]bool, len(snaps))
	for _, snap := range snaps {
		sent[sealKey(snap.Zone)] = true
	}
	ver, err := s.eachZoneStatePaged(operation, func(tx *Tx, state CausalState, st ZoneState) (bool, error) {
		if !st.Installed || sent[sealKey(st.Zone)] {
			return true, nil
		}
		zt, ok, err := zoneTransferOf(tx, state, operation, st.Zone)
		if err != nil || !ok {
			return false, errors.Join(err, ErrConflict)
		}
		seals = append(seals, zoneSeal{Zone: st.Zone, Digest: zt.DataDigest})
		return true, nil
	})
	if err != nil {
		return causal.Digest{}, 0, err
	}
	return regionDigest(seals), ver, nil
}

// FrozenOutgoing lists the outgoing transfers of this disk that are not
// installed and hold frozen zones (see completeInventorySnapshot).
func (s *Store) FrozenOutgoing() ([]string, error) {
	return read(s, func(tx *Tx) ([]string, error) {
		cached, err := s.causalSnapshot(tx)
		if err != nil {
			return nil, err
		}
		var out []string
		for op, t := range cached.state.Transfers {
			if !t.Installed && t.Certificate.From.Storage == cached.storageID && (t.Frozen || zonesFrozen(t)) {
				out = append(out, op)
			}
		}
		return out, nil
	})
}
