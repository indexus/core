package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

var causalKey = []byte("causal-v1")

type ZoneState struct {
	Zone        protocol.ZoneKey
	Frozen      bool
	Sealed      bool
	Transferred bool
	Installed   bool
}

type CausalTransfer struct {
	Frozen      bool
	Certificate causal.Certificate
	Snapshots   []Snapshot
	Emitted     bool
	Installed   bool
	Zones       map[string]ZoneState
}
type CausalState struct {
	Moving    *causal.Holder
	Root      protocol.VNodeDescriptor
	Genesis   causal.Genesis
	Delta     causal.TopologyDelta
	Installed []causal.Token
	Transfers map[string]CausalTransfer
}

func (s CausalState) Replica() (*causal.TopologyReplica, error) {
	replica, err := causal.NewTopologyReplica(s.Root, s.Genesis)
	if err != nil {
		return nil, err
	}
	if err = replica.Merge(s.Delta); err != nil {
		return nil, err
	}
	return replica, nil
}
func (s CausalState) Authority() (*causal.Authority, error) {
	authority, err := causal.NewAuthority(s.Genesis)
	if err != nil {
		return nil, err
	}
	if err = authority.Merge(s.Delta.Certificates); err != nil {
		return nil, err
	}
	if err = authority.MergeZoneTransfers(s.Delta.ZoneTransfers); err != nil {
		return nil, err
	}
	return authority, nil
}

// readCausalControl contains all authority decisions. Warm-zone discovery is
// independent and does not invalidate permission/knowledge caches.
func readCausalControl(tx *bolt.Tx) (CausalState, error) {
	var state CausalState
	err := readJSON(tx.Bucket(metaBucket), causalKey, &state)
	return state, err
}
func readCausal(tx *bolt.Tx) (CausalState, error) {
	state, err := readCausalControl(tx)
	if err == nil {
		err = mergeMigrationZones(tx, &state)
	}
	return state, err
}
func (s *Store) CausalState() (CausalState, error) {
	var state CausalState
	err := s.view(func(tx *bolt.Tx) error { var err error; state, err = readCausal(tx); return err })
	return state, err
}
func (s *Store) CausalHolder(host string) (causal.Holder, error) {
	id, err := s.Identity()
	return causal.Holder{VNode: s.node, Host: host, Storage: id}, err
}

// InitCausal pins the genesis on an empty disk. Learning an existing root never
// makes a new disk writable.
func (s *Store) InitCausal(root protocol.VNodeDescriptor, genesis causal.Genesis) error {
	return s.initCausal(root, genesis, false)
}

// InitCausalReceiver is used only for an explicit host move. It installs no root
// authority, even when the incoming vnode is the original genesis vnode.
func (s *Store) InitCausalReceiver(root protocol.VNodeDescriptor, genesis causal.Genesis) error {
	return s.initCausal(root, genesis, true)
}
func (s *Store) initCausal(root protocol.VNodeDescriptor, genesis causal.Genesis, shadow bool) error {
	return s.update(func(tx *bolt.Tx) error {
		meta := tx.Bucket(metaBucket)
		if meta.Get(causalKey) != nil {
			old, err := readCausal(tx)
			if err != nil {
				return err
			}
			if old.Genesis != genesis || old.Root != root {
				return ErrConflict
			}
			if shadow && old.Moving != nil {
				replica, err := old.Replica()
				if err != nil {
					return err
				}
				placement, _, err := replica.Placement(s.node)
				if err != nil {
					return err
				}
				if placement.Storage == storageID(tx) {
					return ErrNotReady
				}
				for _, transfer := range old.Transfers {
					if !transfer.Installed {
						return ErrNotReady
					}
				}
				old.Moving = nil
				return putJSON(meta, causalKey, old)
			}
			return nil
		}
		populated, err := hasZones(s.rows, tx)
		if err != nil {
			return err
		}
		if meta.Get(viewKey) != nil || populated || tx.Bucket(liveBucket).Stats().BucketN > 1 {
			return fmt.Errorf("cannot initialize authority on an existing data store")
		}
		replica, err := causal.NewTopologyReplica(root, genesis)
		if err != nil {
			return err
		}
		if genesis.Cluster != s.cluster {
			return ErrWrongCluster
		}
		state := CausalState{Root: root, Genesis: genesis, Transfers: map[string]CausalTransfer{}}
		if genesis.Holder.VNode == s.node && !shadow {
			if genesis.Holder.Storage != storageID(tx) {
				return ErrMissingData
			}
			state.Installed = []causal.Token{genesis.Token()}
		}
		if err := putJSON(meta, viewKey, encodeView(replica.Current())); err != nil {
			return err
		}
		return putJSON(meta, causalKey, state)
	})
}

// deltaKnown checks exact content identities in an immutable validated snapshot.
func deltaKnown(cached *causalSnapshot, delta causal.TopologyDelta) bool {
	for _, r := range delta.Retirements {
		if !cached.known[r.Digest()] {
			return false
		}
	}
	for _, intent := range delta.Intents {
		if !cached.known[intent.Digest()] {
			return false
		}
	}
	for _, record := range delta.Activations {
		if !cached.known[causal.Hash(record)] {
			return false
		}
	}
	for _, record := range delta.Placements {
		if !cached.known[causal.Hash(record)] {
			return false
		}
	}
	for _, certificate := range delta.Certificates {
		if !cached.known[certificate.Digest()] {
			return false
		}
	}
	for _, transfer := range delta.ZoneTransfers {
		if !cached.known[transfer.Digest()] {
			return false
		}
	}
	return true
}

var errKnowledgeAlreadyMerged = errors.New("causal knowledge already merged")

func (s *Store) MergeCausal(delta causal.TopologyDelta) error {
	known := false
	err := s.view(func(tx *bolt.Tx) error {
		cached, err := s.causalSnapshot(tx)
		if err != nil {
			return err
		}
		known = deltaKnown(cached, delta)
		return nil
	})
	if err != nil || known {
		return err
	}
	err = s.update(func(tx *bolt.Tx) error {
		cached, err := s.causalSnapshot(tx)
		if err != nil {
			return err
		}
		// Another request may have merged this bundle while we waited for Bolt's
		// writer. Roll back a no-op: even an empty commit would incur fsync.
		if deltaKnown(cached, delta) {
			return errKnowledgeAlreadyMerged
		}
		// Control is immutable and transaction-matched. Only Delta is replaced;
		// discovery remains in its separate transactional journal until freeze.
		state := cached.state
		replica, err := state.Replica()
		if err != nil {
			return err
		}
		if err := replica.Merge(delta); err != nil {
			return err
		}
		next := replica.DeltaSince(nil)
		// Historical point proofs covered by a completed certificate can be valid
		// without adding any persisted fact. Validate them, then avoid a rewrite,
		// cache invalidation and fsync if the canonical closure is unchanged.
		if causal.Hash(next) == cached.inputDigest {
			return errKnowledgeAlreadyMerged
		}
		state.Delta = next
		if err := putJSON(tx.Bucket(metaBucket), viewKey, encodeView(replica.Current())); err != nil {
			return err
		}
		return putJSON(tx.Bucket(metaBucket), causalKey, state)
	})
	if errors.Is(err, errKnowledgeAlreadyMerged) {
		return nil
	}
	return err
}

func installedToken(state CausalState, token causal.Token) bool {
	for _, installed := range state.Installed {
		if installed == token {
			return true
		}
	}
	return false
}

// Transfer snapshots live outside the causal state blob. storeTransfer writes
// the metadata into state and the snapshots under transferBucket/operation;
// loadTransfer reads them back; dropTransferSnapshots releases them once the
// bytes have been installed or collected.
func storeTransfer(tx *bolt.Tx, state *CausalState, operation string, transfer CausalTransfer) error {
	snapshots := transfer.Snapshots
	transfer.Snapshots = nil
	state.Transfers[operation] = transfer
	if err := dropTransferSnapshots(tx, operation); err != nil {
		return err
	}
	if len(snapshots) == 0 {
		return nil
	}
	bucket, err := tx.Bucket(transferBucket).CreateBucket([]byte(operation))
	if err != nil {
		return err
	}
	for _, snap := range snapshots {
		if err := putJSON(bucket, zoneBytes(snap.Zone), snap); err != nil {
			return err
		}
	}
	return nil
}

func loadTransfer(tx *bolt.Tx, state CausalState, operation string) (CausalTransfer, bool, error) {
	transfer, ok := state.Transfers[operation]
	if !ok {
		return transfer, false, nil
	}
	transfer.Snapshots = nil
	bucket := tx.Bucket(transferBucket).Bucket([]byte(operation))
	if bucket == nil {
		return transfer, true, nil
	}
	err := bucket.ForEach(func(_, raw []byte) error {
		var snap Snapshot
		if err := json.Unmarshal(raw, &snap); err != nil {
			return err
		}
		transfer.Snapshots = append(transfer.Snapshots, snap)
		return nil
	})
	return transfer, true, err
}

func dropTransferSnapshots(tx *bolt.Tx, operation string) error {
	transfers := tx.Bucket(transferBucket)
	if transfers == nil || transfers.Bucket([]byte(operation)) == nil {
		return nil
	}
	return transfers.DeleteBucket([]byte(operation))
}

// PrepareCausal freezes only the selected region and captures its final bytes in
// that same disk transaction. Other authority tokens remain independently live.
func (s *Store) PrepareCausal(operation string, token causal.Token, target causal.Holder, region causal.Region) (CausalTransfer, error) {
	return s.captureCausal(operation, token, target, region, true)
}
func (s *Store) CaptureCausal(operation string, token causal.Token, target causal.Holder, region causal.Region) (CausalTransfer, error) {
	return s.captureCausal(operation, token, target, region, false)
}
func (s *Store) captureCausal(operation string, token causal.Token, target causal.Holder, region causal.Region, freeze bool) (CausalTransfer, error) {
	var result CausalTransfer
	// The warm capture only bounds the copy; its snapshot is refreshed by the
	// mirror rounds and replaced by the frozen final inventory. Reading it in a
	// read transaction keeps the region scan off the writer lock, so live writes
	// to other zones are not stalled for the duration. The intent itself is
	// persisted in a short write transaction. A freeze must read the final
	// inventory atomically with the fence and therefore keeps the single
	// write transaction.
	var warm []Snapshot
	var warmBarrier uint64
	var warmDigest causal.Digest
	if !freeze {
		err := s.view(func(tx *bolt.Tx) error {
			var err error
			warm, warmBarrier, err = s.scanRegion(tx, region)
			return err
		})
		if err != nil {
			return result, err
		}
		// Warm snapshots are detached advisory copy input. Canonical sorting
		// and hashing cannot authorize a flip, so do that work off the writer.
		sortSnapshots(warm)
		warmDigest = causal.Hash(warm)
	}
	err := s.update(func(tx *bolt.Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		if old, ok := state.Transfers[operation]; ok {
			if old.Certificate.Operation != operation || len(old.Certificate.Outputs) == 0 || old.Certificate.Previous != token || old.Certificate.Outputs[0] != (causal.Grant{Region: region, Holder: target}) {
				return ErrConflict
			}
			if old.Frozen {
				var err error
				result, _, err = loadTransfer(tx, state, operation)
				return err
			}
		}
		grant, outputs, err := s.transferOutputs(tx, state, operation, token, target, region)
		if err != nil {
			return err
		}
		result.Frozen = freeze
		result.Certificate = causal.Certificate{Cluster: s.cluster, Operation: operation, Previous: token, From: grant.Holder, Outputs: outputs}
		if freeze {
			result.Snapshots, result.Certificate.Barrier, err = s.scanRegion(tx, region)
			if err != nil {
				return err
			}
		} else {
			result.Snapshots, result.Certificate.Barrier = warm, warmBarrier
		}
		if freeze {
			// The final inventory and its fence remain one atomic write TX.
			sortSnapshots(result.Snapshots)
			result.Certificate.DataDigest = causal.Hash(result.Snapshots)
		} else {
			result.Certificate.DataDigest = warmDigest
		}
		stored := result
		oldZones := map[string]ZoneState{}
		if old, ok := state.Transfers[operation]; ok && old.Zones != nil {
			oldZones = old.Zones
		}
		stored.Zones = mergeZoneStates(oldZones, result.Snapshots, freeze)
		result.Zones = stored.Zones
		if !freeze {
			// A restarted warm copy refreshes its boundary; persisting the
			// provisional snapshots would only cost a region-sized write.
			stored.Snapshots = nil
		}
		if !freeze {
			// Per-zone frozen snapshots may already exist after an interrupted
			// warm handoff. They define immutable sequence barriers and must
			// survive this metadata refresh.
			state.Transfers[operation] = stored
		} else if err := storeTransfer(tx, &state, operation, stored); err != nil {
			return err
		}
		if err := putJSON(tx.Bucket(metaBucket), causalKey, state); err != nil {
			return err
		}
		return s.checkCapacity(tx)
	})
	return result, err
}

// transferOutputs validates that this disk may hand region out of token and
// returns the consumed grant with the certificate outputs.
func (s *Store) transferOutputs(tx *bolt.Tx, state CausalState, operation string, token causal.Token, target causal.Holder, region causal.Region) (causal.Grant, []causal.Grant, error) {
	if err := coldOutgoingAllowed(tx, operation, token, target, region); err != nil {
		return causal.Grant{}, nil, err
	}
	authority, err := state.Authority()
	if err != nil {
		return causal.Grant{}, nil, err
	}
	grant, err := authority.Grant(token)
	if err != nil {
		return causal.Grant{}, nil, err
	}
	if !installedToken(state, token) || grant.Holder.VNode != s.node || grant.Holder.Storage != storageID(tx) {
		return causal.Grant{}, nil, ErrNotOwner
	}
	if _, used := authority.Successor(token); used {
		return causal.Grant{}, nil, ErrConflict
	}
	if operation == "" || !target.Valid() || target == grant.Holder || !region.Valid() {
		return causal.Grant{}, nil, ErrConflict
	}
	overlap, ok := grant.Region.Intersect(region)
	if !ok || overlap != region {
		return causal.Grant{}, nil, ErrConflict
	}
	for _, pending := range state.Transfers {
		if pending.Certificate.Previous == token && pending.Certificate.Operation != operation {
			return causal.Grant{}, nil, ErrConflict
		}
	}
	outputs := []causal.Grant{{Region: region, Holder: target}}
	for _, remaining := range grant.Region.Subtract(region) {
		outputs = append(outputs, causal.Grant{Region: remaining, Holder: grant.Holder})
	}
	return grant, outputs, nil
}

// scanRegion snapshots every live zone inside region with its replay receipts.
func (s *Store) scanRegion(tx *bolt.Tx, region causal.Region) ([]Snapshot, uint64, error) {
	var snapshots []Snapshot
	var barrier uint64
	inside := func(z protocol.ZoneKey) (bool, error) { return region.Contains(z.ID), nil }
	err := s.eachZone(context.Background(), tx, nil, rowsWithPayloads, inside, func(z protocol.ZoneKey, _ *bolt.Bucket, rows []*row) error {
		snap, err := s.snapshotOfRows(context.Background(), tx, z, rows, true)
		if err != nil {
			return err
		}
		snapshots = append(snapshots, snap)
		barrier = max(barrier, snap.Seq)
		return nil
	})
	return snapshots, barrier, err
}

// dropLiveZone removes a zone's rows, sequence, receipts and history.
func (s *Store) dropLiveZone(tx *bolt.Tx, key []byte) error {
	z, err := zoneFromBytes(key)
	if err != nil {
		return err
	}
	if err := s.rows.drop(tx, z); err != nil {
		return err
	}
	if history := tx.Bucket(historyBucket); history.Bucket(key) != nil {
		return history.DeleteBucket(key)
	}
	return nil
}

func zoneFromBytes(key []byte) (protocol.ZoneKey, error) {
	for i, b := range key {
		if b == 0 {
			return protocol.NewZoneKey(string(key[:i]), string(key[i+1:]))
		}
	}
	return protocol.ZoneKey{}, ErrConflict
}

// StageCausal reserves data and replay receipts before a donor emits authority.
func (s *Store) StageCausal(transfer CausalTransfer) error {
	return s.update(func(tx *bolt.Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		if state.Moving != nil || tx.Bucket(metaBucket).Get(coldDrainKey) != nil {
			if old, ok := state.Transfers[transfer.Certificate.Operation]; ok && old.Installed && old.Certificate.Digest() == transfer.Certificate.Digest() {
				return nil
			}
			return ErrNotReady
		}
		authority, err := state.Authority()
		if err != nil {
			return err
		}
		c := transfer.Certificate
		sortSnapshots(transfer.Snapshots)
		if !transfer.Frozen || len(c.Outputs) == 0 || c.Outputs[0].Holder.VNode != s.node || c.Outputs[0].Holder.Storage != storageID(tx) || causal.Hash(transfer.Snapshots) != c.DataDigest {
			return ErrConflict
		}
		if err := authority.Add(c); err != nil {
			return err
		}
		if old, ok := state.Transfers[c.Operation]; ok {
			if old.Certificate.Operation != "" {
				if old.Certificate.Digest() != c.Digest() {
					return ErrConflict
				}
				return nil
			}
		}
		for _, snap := range transfer.Snapshots {
			actual, err := protocol.NewZoneKey(snap.Zone.Collection, snap.Zone.Location)
			if err != nil || actual != snap.Zone {
				return ErrConflict
			}
			if !c.Outputs[0].Region.Contains(snap.Zone.ID) {
				return ErrConflict
			}
			staged, e := stagedZone(tx, c.Operation, snap.Zone)
			if errors.Is(e, ErrNotReady) {
				if err := stageSnapshot(tx, c.Operation, c.From.VNode, snap); err != nil {
					return err
				}
			} else if e != nil {
				return e
			} else {
				header, err := readStageHeader(staged)
				if err != nil {
					return err
				}
				if header.Source != c.From.VNode {
					return ErrConflict
				}
			}
			seal, err := snap.Seal()
			if err != nil {
				return err
			}
			if err := certifyZone(tx, c.Operation, c.From.VNode, seal); err != nil {
				return err
			}
		}
		transfer.Emitted = false
		transfer.Installed = false
		if old, ok := state.Transfers[c.Operation]; ok && old.Zones != nil {
			transfer.Zones = mergeKeepZoneFlags(old.Zones, transfer.Zones)
		}
		if err := storeTransfer(tx, &state, c.Operation, transfer); err != nil {
			return err
		}
		if err := putJSON(tx.Bucket(metaBucket), causalKey, state); err != nil {
			return err
		}
		return s.checkCapacity(tx)
	})
}

// EmitCausal is the irreversible point. The disk consumes the parent before the
// certificate leaves the sender; retries return the same successor after restart.
func (s *Store) EmitCausal(operation string) (causal.Certificate, error) {
	var result causal.Certificate
	err := s.update(func(tx *bolt.Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		transfer, ok := state.Transfers[operation]
		if !ok {
			return ErrNotReady
		}
		result = transfer.Certificate
		if !transfer.Frozen {
			return ErrNotReady
		}
		for _, st := range transfer.Zones {
			if !st.Transferred {
				return fmt.Errorf("%w: zone %s/%s not TRANSFERRED", ErrNotReady, st.Zone.Collection, st.Zone.Location)
			}
		}
		if result.From.VNode != s.node {
			return ErrNotOwner
		}
		if transfer.Emitted {
			return nil
		}
		authority, err := state.Authority()
		if err != nil {
			return err
		}
		if err := authority.Add(result); err != nil {
			return err
		}
		state.Delta.Certificates = append(state.Delta.Certificates, result)
		kept := state.Delta.ZoneTransfers[:0]
		for _, z := range state.Delta.ZoneTransfers {
			if z.Operation != operation {
				kept = append(kept, z)
			}
		}
		state.Delta.ZoneTransfers = kept
		for i, grant := range result.Outputs {
			if grant.Holder == result.From {
				state.Installed = append(state.Installed, causal.Token{Certificate: result.Digest(), Index: i})
			}
		}
		transfer.Emitted = true
		state.Transfers[operation] = transfer
		return putJSON(tx.Bucket(metaBucket), causalKey, state)
	})
	return result, err
}

// InstallCausal mounts certified bytes, replay receipts and authority atomically.
// Gossip alone never calls this method or installs writable grants.
func (s *Store) InstallCausal(c causal.Certificate) error {
	return s.update(func(tx *bolt.Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		transfer, ok, err := loadTransfer(tx, state, c.Operation)
		if err != nil {
			return err
		}
		if !ok || transfer.Certificate.Digest() != c.Digest() {
			return ErrNotReady
		}
		if transfer.Installed {
			return nil
		}
		authority, err := state.Authority()
		if err != nil {
			return err
		}
		if err := authority.Add(c); err != nil {
			return err
		}
		if c.Outputs[0].Holder.VNode != s.node || c.Outputs[0].Holder.Storage != storageID(tx) {
			return ErrNotOwner
		}
		already := map[string]bool{}
		for _, st := range transfer.Zones {
			if st.Installed {
				already[sealKey(st.Zone)] = true
			}
		}
		for _, snap := range transfer.Snapshots {
			if already[sealKey(snap.Zone)] {
				continue
			}
			if err := s.dropLiveZone(tx, zoneBytes(snap.Zone)); err != nil {
				return err
			}
		}
		// Reuse the existing certified activation path, with no source GC here.
		// Zones already mounted by InstallZone keep their live ACKs; the region
		// certificate only mounts stragglers and consumes the grant.
		receipts := map[string]Receipt{}
		for _, snap := range transfer.Snapshots {
			if already[sealKey(snap.Zone)] {
				continue
			}
			seal, err := snap.Seal()
			if err != nil {
				return err
			}
			receipts[sealKey(snap.Zone)] = Receipt{Source: c.From.VNode, Target: s.node, Seal: seal}
		}
		if err := s.installReceipts(tx, c.Operation, receipts); err != nil {
			return err
		}
		state.Delta.Certificates = append(state.Delta.Certificates, c)
		state.Installed = append(state.Installed, causal.Token{Certificate: c.Digest(), Index: 0})
		transfer.Installed = true
		transfer.Snapshots = nil
		state.Transfers[c.Operation] = transfer
		if err := dropTransferSnapshots(tx, c.Operation); err != nil {
			return err
		}
		if err := putJSON(tx.Bucket(metaBucket), causalKey, state); err != nil {
			return err
		}
		return s.checkCapacity(tx)
	})
}

// CompleteCausal is called only after the receiver's durable install response.
// The certificate remains forever as a forwarding fence; source bytes may go.
// The decision is one short transaction; the transferred zones are then
// collected in bounded batches so the writer lock is never held for a whole
// region. The frozen inventory doubles as the durable work list, so a restart
// resumes collection through CollectTransferred.
func (s *Store) CompleteCausal(operation string) error {
	err := s.update(func(tx *bolt.Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		transfer, ok := state.Transfers[operation]
		if !ok || !transfer.Emitted || transfer.Certificate.From.VNode != s.node {
			return ErrNotReady
		}
		if transfer.Installed {
			return nil
		}
		// Keep the decision and fence; the acknowledged receiver owns the bytes.
		transfer.Installed = true
		transfer.Snapshots = nil
		state.Transfers[operation] = transfer
		if err := dropMigrationZones(tx, operation); err != nil {
			return err
		}
		return putJSON(tx.Bucket(metaBucket), causalKey, state)
	})
	if err != nil {
		return err
	}
	// Collection is off the join's critical path: the receiver's activation
	// waits for every donor to complete, and a region has no writer until then.
	go func() { _ = s.CollectTransferred(operation) }()
	return nil
}

// collectBatchZones bounds one collection transaction.
const collectBatchZones = 1000

// CollectTransferred releases the source bytes of an installed transfer in
// batches, skipping zones a later installed descendant grant owns again. It
// is idempotent and safe to call after a restart.
func (s *Store) CollectTransferred(operation string) error {
	// Resume asks again for every installed transfer on each maintenance tick.
	// Without staged bytes both branches of collectBatch change nothing, but a
	// Bolt write transaction still commits a new meta page: an idle node would
	// write every ten seconds and void every cache keyed by the transaction id.
	var staged bool
	if err := s.view(func(tx *bolt.Tx) error {
		transfers := tx.Bucket(transferBucket)
		staged = transfers != nil && transfers.Bucket([]byte(operation)) != nil
		return nil
	}); err != nil || !staged {
		return err
	}
	for {
		remaining, err := s.collectBatch(operation)
		if err != nil || remaining == 0 {
			return err
		}
	}
}

func (s *Store) collectBatch(operation string) (remaining int, err error) {
	err = s.update(func(tx *bolt.Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		transfer, ok := state.Transfers[operation]
		if !ok || !transfer.Installed || transfer.Certificate.From.VNode != s.node {
			return dropTransferSnapshots(tx, operation)
		}
		work := tx.Bucket(transferBucket).Bucket([]byte(operation))
		if work == nil {
			return nil
		}
		authority, err := state.Authority()
		if err != nil {
			return err
		}
		var returned []causal.Region
		for _, token := range state.Installed {
			grant, err := authority.Grant(token)
			if err != nil {
				return err
			}
			for token != authority.Genesis.Token() {
				if token.Certificate == transfer.Certificate.Digest() {
					if token.Index == 0 {
						returned = append(returned, grant.Region)
					}
					break
				}
				token = authority.Certificates[token.Certificate].Previous
			}
		}
		var keys [][]byte
		cursor := work.Cursor()
		for key, _ := cursor.First(); key != nil && len(keys) < collectBatchZones; key, _ = cursor.Next() {
			keys = append(keys, bytes.Clone(key))
		}
		for _, key := range keys {
			z, err := zoneFromBytes(key)
			if err != nil {
				return err
			}
			// A later installed descendant owns these bytes now, even if it has
			// already begun another handoff. An old ACK cannot collect them.
			keep := false
			for _, region := range returned {
				keep = keep || region.Contains(z.ID)
			}
			if !keep {
				if err := s.dropLiveZone(tx, key); err != nil {
					return err
				}
			}
			if err := work.Delete(key); err != nil {
				return err
			}
		}
		if k, _ := work.Cursor().First(); k == nil {
			if err := dropTransferSnapshots(tx, operation); err != nil {
				return err
			}
			remaining = 0
		} else {
			remaining = 1
		}
		return s.checkCapacity(tx)
	})
	return remaining, err
}

// CausalInventory refuses a partial cross-node read while local transfers are
// unresolved. Stable snapshots are read under the same Bolt transaction.
func (s *Store) CausalInventory() ([]Snapshot, error) { return s.causalInventory(nil) }

func (s *Store) CausalInitialized() (bool, error) {
	var initialized bool
	err := s.view(func(tx *bolt.Tx) error { initialized = tx.Bucket(metaBucket).Get(causalKey) != nil; return nil })
	return initialized, err
}

func (s *Store) BeginCausalMove(target causal.Holder) error {
	return s.update(func(tx *bolt.Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		if coldBusy(tx) {
			return ErrNotReady
		}
		if !target.Valid() || target.VNode != s.node || target.Storage == storageID(tx) {
			return ErrConflict
		}
		if state.Moving != nil {
			if *state.Moving == target {
				return nil
			}
			return ErrConflict
		}
		replica, err := state.Replica()
		if err != nil {
			return err
		}
		holder, _, err := replica.Placement(s.node)
		if err != nil {
			return err
		}
		if holder.Storage != storageID(tx) {
			return ErrNotOwner
		}
		if tx.Bucket(stagingBucket).Stats().BucketN > 1 {
			return ErrNotReady
		}
		for _, transfer := range state.Transfers {
			if !transfer.Installed {
				return ErrNotReady
			}
		}
		state.Moving = &target
		return putJSON(tx.Bucket(metaBucket), causalKey, state)
	})
}

// PublishCausalMove persists the sole placement successor on the old holder's
// disk. Every token in the current XOR cell must already be delivered.
func (s *Store) PublishCausalMove() (causal.PlacementRecord, error) {
	var move causal.PlacementRecord
	err := s.update(func(tx *bolt.Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		if state.Moving == nil {
			return ErrNotReady
		}
		replica, err := state.Replica()
		if err != nil {
			return err
		}
		from, previous, err := replica.Placement(s.node)
		if err != nil {
			return err
		}
		if from == *state.Moving {
			for _, p := range state.Delta.Placements {
				if p.Digest() == previous {
					move = p
					return nil
				}
			}
			return ErrConflict
		}
		if from.Storage != storageID(tx) {
			return ErrNotOwner
		}
		move = causal.PlacementRecord{VNode: s.node, Operation: fmt.Sprintf("move:%x", causal.Hash(*state.Moving)), Previous: previous, From: from, To: *state.Moving, Dependencies: replica.Frontier()}
		for _, transfer := range state.Transfers {
			c := transfer.Certificate
			if !transfer.Installed {
				return ErrNotReady
			}
			if c.From == from && c.Outputs[0].Holder == move.To {
				move.Proof = append(move.Proof, causal.Token{Certificate: c.Digest(), Index: 0})
			}
		}
		if err := replica.Merge(causal.TopologyDelta{Placements: []causal.PlacementRecord{move}}); err != nil {
			return err
		}
		state.Delta = replica.DeltaSince(nil)
		return putJSON(tx.Bucket(metaBucket), causalKey, state)
	})
	return move, err
}

// PreloadCausal keeps the source writable. The final seal is checked only after
// source freeze and contiguous mirror catchup, before certificate emission.
func (s *Store) PreloadCausal(offer CausalTransfer) (map[string]uint64, error) {
	state, err := s.CausalState()
	if err != nil {
		return nil, err
	}
	if state.Moving != nil {
		return nil, ErrNotReady
	}
	c := offer.Certificate
	if old, ok := state.Transfers[c.Operation]; ok && old.Installed {
		if old.Certificate.Digest() != c.Digest() {
			return nil, ErrConflict
		}
		progress := map[string]uint64{}
		for _, snap := range offer.Snapshots {
			progress[sealKey(snap.Zone)] = snap.Seq
		}
		return progress, nil
	}
	authority, err := state.Authority()
	if err != nil {
		return nil, err
	}
	if len(c.Outputs) == 0 || c.Outputs[0].Holder.VNode != s.node {
		return nil, ErrConflict
	}
	identity, err := s.Identity()
	if err != nil {
		return nil, err
	}
	if c.Outputs[0].Holder.Storage != identity {
		return nil, ErrConflict
	}
	if causal.Hash(offer.Snapshots) != c.DataDigest {
		if len(offer.Snapshots) == 0 {
			return nil, ErrConflict
		}
		for _, snap := range offer.Snapshots {
			if !c.Outputs[0].Region.Contains(snap.Zone.ID) {
				return nil, ErrConflict
			}
		}
	}
	if err := authority.Add(c); err != nil {
		return nil, err
	}
	for _, snap := range offer.Snapshots {
		if !c.Outputs[0].Region.Contains(snap.Zone.ID) {
			return nil, ErrConflict
		}
	}
	return s.Prepare(c.Operation, c.From.VNode, offer.Snapshots)
}
