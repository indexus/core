package storage

import (
	"encoding/json"
	"maps"
	"sort"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

func NormalizeSnapshots(snaps []Snapshot) {
	sortSnapshots(snaps)
}

func sortSnapshots(snaps []Snapshot) {
	sort.Slice(snaps, func(i, j int) bool {
		if snaps[i].Zone.Collection != snaps[j].Zone.Collection {
			return snaps[i].Zone.Collection < snaps[j].Zone.Collection
		}
		return snaps[i].Zone.Location < snaps[j].Zone.Location
	})
}

func mergeKeepZoneFlags(old, incoming map[string]ZoneState) map[string]ZoneState {
	out := make(map[string]ZoneState, len(old)+len(incoming))
	for k, st := range old {
		out[k] = st
	}
	for k, st := range incoming {
		cur := out[k]
		if st.Zone.Collection != "" && st.Zone.Location != "" {
			cur.Zone = st.Zone
		}
		cur.Frozen = cur.Frozen || st.Frozen
		cur.Sealed = cur.Sealed || st.Sealed
		cur.Transferred = cur.Transferred || st.Transferred
		cur.Installed = cur.Installed || st.Installed
		out[k] = cur
	}
	return out
}

func mergeZoneStates(old map[string]ZoneState, snaps []Snapshot, frozen bool) map[string]ZoneState {
	out := make(map[string]ZoneState, len(old)+len(snaps))
	for k, st := range old {
		out[k] = st
	}
	for _, snap := range snaps {
		key := sealKey(snap.Zone)
		st := out[key]
		st.Zone = snap.Zone
		if frozen {
			st.Frozen = true
		}
		out[key] = st
	}
	return out
}

func regionFrozenFor(state CausalState, z protocol.ZoneKey, storageID string) bool {
	for _, transfer := range state.Transfers {
		if !transfer.Frozen || transfer.Emitted || transfer.Certificate.From.Storage != storageID {
			continue
		}
		if len(transfer.Certificate.Outputs) == 0 || !transfer.Certificate.Outputs[0].Region.Contains(z.ID) {
			continue
		}
		if st, ok := transfer.Zones[sealKey(z)]; ok && st.Transferred {
			continue
		}
		return true
	}
	return false
}

func descendantsTransferred(zones map[string]ZoneState, parent protocol.ZoneKey) bool {
	for _, st := range zones {
		if parent.IsAncestorOf(st.Zone) && !st.Transferred {
			return false
		}
	}
	return true
}

func (s *Store) noteMigrationZone(tx *bolt.Tx, z protocol.ZoneKey) error {
	if tx.Bucket(metaBucket).Get(causalKey) == nil {
		return nil
	}
	cached, err := s.causalSnapshot(tx)
	if err != nil {
		return err
	}
	state := cached.state
	changed := false
	for op, transfer := range state.Transfers {
		if transfer.Emitted || transfer.Frozen || transfer.Certificate.From.VNode != s.node {
			continue
		}
		if len(transfer.Certificate.Outputs) == 0 || !transfer.Certificate.Outputs[0].Region.Contains(z.ID) {
			continue
		}
		key := sealKey(z)
		if _, ok := transfer.Zones[key]; ok {
			continue
		}
		// The cached snapshot is immutable, including across rolled-back
		// transactions. Copy only the maps this registration changes.
		if !changed {
			state.Transfers = maps.Clone(state.Transfers)
		}
		transfer.Zones = maps.Clone(transfer.Zones)
		if transfer.Zones == nil {
			transfer.Zones = map[string]ZoneState{}
		}
		transfer.Zones[key] = ZoneState{Zone: z}
		state.Transfers[op] = transfer
		changed = true
	}
	if !changed {
		return nil
	}
	// Registration changes only the detached transfer-zone maps above. Facts,
	// placements and all permission predicates remain unchanged. Retain the
	// decoded immutable control snapshot under its exact encoded bytes: the next
	// write in this group must not decode the entire growing migration again.
	// Rollback is safe because a reader matches control bytes from its own TX,
	// never a transaction ID or this publication's timing.
	raw, err := json.Marshal(state)
	if err != nil {
		return err
	}
	if err := tx.Bucket(metaBucket).Put(causalKey, raw); err != nil {
		return err
	}
	next := &causalSnapshot{causalKnowledge: cached.causalKnowledge, raw: raw, state: state, storageID: cached.storageID}
	s.causalCacheMu.Lock()
	s.causalPrevious.Store(s.causalCache.Load())
	s.causalCache.Store(next)
	s.causalCacheMu.Unlock()
	return nil
}

func putTransferSnapshot(tx *bolt.Tx, operation string, snap Snapshot) error {
	parent := tx.Bucket(transferBucket)
	bucket := parent.Bucket([]byte(operation))
	if bucket == nil {
		var err error
		bucket, err = parent.CreateBucket([]byte(operation))
		if err != nil {
			return err
		}
	}
	return putJSON(bucket, zoneBytes(snap.Zone), snap)
}

func snapshotOf(tx *bolt.Tx, z protocol.ZoneKey) (Snapshot, error) {
	live := tx.Bucket(liveBucket).Bucket(zoneBytes(z))
	return snapshot(live, z, true)
}

func (s *Store) LoadCausalTransfer(operation string) (CausalTransfer, bool, error) {
	var transfer CausalTransfer
	var ok bool
	err := s.db.View(func(tx *bolt.Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		transfer, ok, err = loadTransfer(tx, state, operation)
		return err
	})
	return transfer, ok, err
}

func (s *Store) FreezeRegion(operation string) (CausalTransfer, error) {
	transfer, ok, err := s.LoadCausalTransfer(operation)
	if err != nil {
		return CausalTransfer{}, err
	}
	if !ok || len(transfer.Certificate.Outputs) == 0 {
		return CausalTransfer{}, ErrNotReady
	}
	return s.PrepareCausal(operation, transfer.Certificate.Previous, transfer.Certificate.Outputs[0].Holder, transfer.Certificate.Outputs[0].Region)
}

func transferSnapshot(tx *bolt.Tx, operation string, zone protocol.ZoneKey) (Snapshot, error) {
	bucket := tx.Bucket(transferBucket).Bucket([]byte(operation))
	if bucket == nil {
		return Snapshot{}, ErrNotReady
	}
	var snap Snapshot
	if err := readJSON(bucket, zoneBytes(zone), &snap); err != nil {
		return Snapshot{}, err
	}
	return snap, nil
}

// Single-zone entry points share the same transactions as their batch forms.
func (s *Store) FreezeZone(operation string, zone protocol.ZoneKey) (Snapshot, error) {
	snapshots, err := s.FreezeZones(operation, []protocol.ZoneKey{zone})
	if err != nil {
		return Snapshot{}, err
	}
	return snapshots[0], nil
}
func (s *Store) EmitZoneTransfer(operation string, zone protocol.ZoneKey) (causal.ZoneTransfer, error) {
	transfers, err := s.EmitZoneTransfers(operation, []protocol.ZoneKey{zone})
	if err != nil {
		return causal.ZoneTransfer{}, err
	}
	return transfers[0], nil
}
func (s *Store) StageZone(operation, source string, snapshot Snapshot) error {
	return s.StageZones(operation, source, []Snapshot{snapshot})
}
func (s *Store) InstallZone(operation string, transfer causal.ZoneTransfer) error {
	return s.InstallZones(operation, []causal.ZoneTransfer{transfer})
}

func restageSnapshot(tx *bolt.Tx, operation, source string, snap Snapshot) error {
	session, err := tx.Bucket(stagingBucket).CreateBucketIfNotExists([]byte(operation))
	if err != nil {
		return err
	}
	if session.Bucket(zoneBytes(snap.Zone)) != nil {
		if err := session.DeleteBucket(zoneBytes(snap.Zone)); err != nil {
			return err
		}
	}
	return stageSnapshot(tx, operation, source, snap)
}

// Batch operations are atomic; an empty batch is a side-effect-free no-op.
func (s *Store) FreezeZones(operation string, zones []protocol.ZoneKey) ([]Snapshot, error) {
	if len(zones) == 0 {
		return nil, nil
	}
	snaps := make([]Snapshot, len(zones))
	err := s.db.Update(func(tx *bolt.Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		transfer, ok := state.Transfers[operation]
		if !ok {
			return ErrNotReady
		}
		if transfer.Certificate.From.VNode != s.node {
			return ErrNotOwner
		}
		if transfer.Emitted {
			return ErrConflict
		}
		if transfer.Zones == nil {
			transfer.Zones = map[string]ZoneState{}
		}
		for i, zone := range zones {
			if len(transfer.Certificate.Outputs) == 0 || !transfer.Certificate.Outputs[0].Region.Contains(zone.ID) {
				return ErrConflict
			}
			key := sealKey(zone)
			st := transfer.Zones[key]
			st.Zone = zone
			if st.Frozen {
				if existing, e := transferSnapshot(tx, operation, zone); e == nil {
					snaps[i] = existing
					continue
				}
				snap, err := snapshotOf(tx, zone)
				if err != nil {
					return err
				}
				snaps[i] = snap
				continue
			}
			if !descendantsTransferred(transfer.Zones, zone) {
				return ErrNotReady
			}
			snap, err := snapshotOf(tx, zone)
			if err != nil {
				return err
			}
			st.Frozen = true
			transfer.Zones[key] = st
			if err := putTransferSnapshot(tx, operation, snap); err != nil {
				return err
			}
			snaps[i] = snap
		}
		stored := transfer
		stored.Snapshots = nil
		state.Transfers[operation] = stored
		return putJSON(tx.Bucket(metaBucket), causalKey, state)
	})
	return snaps, err
}

func (s *Store) EmitZoneTransfers(operation string, zones []protocol.ZoneKey) ([]causal.ZoneTransfer, error) {
	if len(zones) == 0 {
		return nil, nil
	}
	out := make([]causal.ZoneTransfer, len(zones))
	err := s.db.Update(func(tx *bolt.Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		transfer, ok := state.Transfers[operation]
		if !ok {
			return ErrNotReady
		}
		if transfer.Certificate.From.VNode != s.node {
			return ErrNotOwner
		}
		authority, err := state.Authority()
		if err != nil {
			return err
		}
		for i, zone := range zones {
			key := sealKey(zone)
			st, ok := transfer.Zones[key]
			if !ok || !st.Frozen {
				return ErrNotReady
			}
			if !descendantsTransferred(transfer.Zones, zone) {
				return ErrNotReady
			}
			snap, err := transferSnapshot(tx, operation, zone)
			if err != nil {
				return err
			}
			barrier := snap.Seq
			zt := causal.ZoneTransfer{
				Operation: operation,
				Zone:      zone,
				From:      transfer.Certificate.From,
				To:        transfer.Certificate.Outputs[0].Holder,
				Seq:       barrier,
			}
			if st.Transferred {
				for _, existing := range state.Delta.ZoneTransfers {
					if existing.Operation == operation && existing.Zone.Collection == zone.Collection && existing.Zone.Location == zone.Location {
						zt = existing
						break
					}
				}
				out[i] = zt
				continue
			}
			if err := authority.AddZoneTransfer(zt); err != nil {
				return err
			}
			state.Delta.ZoneTransfers = append(state.Delta.ZoneTransfers, zt)
			st.Transferred = true
			st.Zone = zone
			transfer.Zones[key] = st
			out[i] = zt
		}
		stored := transfer
		stored.Snapshots = nil
		state.Transfers[operation] = stored
		return putJSON(tx.Bucket(metaBucket), causalKey, state)
	})
	return out, err
}

func (s *Store) StageZones(operation, source string, snaps []Snapshot) error {
	if len(snaps) == 0 {
		return nil
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		if state.Moving != nil || tx.Bucket(metaBucket).Get(coldDrainKey) != nil {
			allInstalled := true
			for _, snap := range snaps {
				if !state.Transfers[operation].Zones[sealKey(snap.Zone)].Installed {
					allInstalled = false
				}
			}
			if allInstalled {
				return nil
			}
			return ErrNotReady
		}
		if state.Transfers == nil {
			state.Transfers = map[string]CausalTransfer{}
		}
		transfer := state.Transfers[operation]
		if transfer.Zones == nil {
			transfer.Zones = map[string]ZoneState{}
		}
		changed := false
		for _, snap := range snaps {
			key := sealKey(snap.Zone)
			st := transfer.Zones[key]
			// Installation is irreversible. A delayed copy must not replace the
			// certified base, or recreate staging after regional completion.
			if st.Installed {
				continue
			}
			if err := restageSnapshot(tx, operation, source, snap); err != nil {
				return err
			}
			seal, err := snap.Seal()
			if err != nil {
				return err
			}
			if err := certifyZone(tx, operation, source, seal); err != nil {
				return err
			}
			st.Zone = snap.Zone
			st.Sealed = true
			transfer.Zones[key] = st
			changed = true
		}
		if !changed {
			return nil
		}
		state.Transfers[operation] = transfer
		if err := putJSON(tx.Bucket(metaBucket), causalKey, state); err != nil {
			return err
		}
		return s.checkCapacity(tx)
	})
}

func (s *Store) InstallZones(operation string, zts []causal.ZoneTransfer) error {
	if len(zts) == 0 {
		return nil
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		identity := string(tx.Bucket(metaBucket).Get([]byte("storage-id")))
		replica, err := state.Replica()
		if err != nil {
			return err
		}
		if err := replica.Merge(causal.TopologyDelta{ZoneTransfers: zts}); err != nil {
			return err
		}
		state.Delta = replica.DeltaSince(nil)
		if state.Transfers == nil {
			state.Transfers = map[string]CausalTransfer{}
		}
		transfer := state.Transfers[operation]
		if transfer.Zones == nil {
			transfer.Zones = map[string]ZoneState{}
		}
		for _, zt := range zts {
			if zt.Operation != operation {
				return ErrConflict
			}
			if zt.To.VNode != s.node || zt.To.Storage != identity {
				return ErrNotOwner
			}
			key := sealKey(zt.Zone)
			st := transfer.Zones[key]
			if st.Installed {
				continue
			}
			staged, err := stagedZone(tx, operation, zt.Zone)
			if err != nil {
				return err
			}
			var header stageHeader
			if err := readJSON(staged, []byte("header"), &header); err != nil {
				return err
			}
			if header.Certified == nil {
				return ErrNotReady
			}
			if header.Certified.Zone != zt.Zone || header.Certified.Seq != zt.Seq {
				return ErrSequence
			}
			receipt := Receipt{Source: zt.From.VNode, Target: s.node, Seal: *header.Certified}
			if err := s.installStagedZone(tx, operation, receipt); err != nil {
				return err
			}
			st.Zone = zt.Zone
			st.Sealed = true
			st.Transferred = true
			st.Installed = true
			transfer.Zones[key] = st
		}
		state.Transfers[operation] = transfer
		if err := putJSON(tx.Bucket(metaBucket), causalKey, state); err != nil {
			return err
		}
		return s.checkCapacity(tx)
	})
}
