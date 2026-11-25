package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/indexus/go-indexus-core/internal/tree"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/indexus/go-indexus-core/internal/causal"
)

var causalKey = []byte("causal-v1")

// knowledgeKey holds CausalState.Delta, the certified knowledge, since E5b.
// Handoff phases rewrite the control document many times without changing the
// knowledge; it is rewritten only when it changes. The control document keeps
// its digest, so the control bytes that caches key on still change with it.
var knowledgeKey = []byte("causal-v1-knowledge")

// controlVersionKey holds sha256 of the control document, written with it.
// Readers compare these 32 bytes to know their cached decode is current,
// instead of reading and comparing the document, several MB during a split:
// that was a third of a source's CPU, on every write (REM-87).
var controlVersionKey = []byte("causal-v1-version")

// controlValueReads counts reads of the whole control document, for tests.
var controlValueReads atomic.Int64

// controlVersion is the version of the control document in tx (sha256 of
// its bytes, written with it), nil if there is none.
func controlVersion(tx *Tx) []byte { return tx.value(meta(controlVersionKey)) }

type ZoneState struct {
	Zone        tree.ZoneKey
	Frozen      bool
	Sealed      bool
	Transferred bool
	Installed   bool
	// Acked is set on the source once the receiver acknowledged the zone's
	// install: the region stage need not carry it (regionDigest).
	Acked bool `json:",omitempty"`
}

type CausalTransfer struct {
	// Discovered is committed after the initial key inventory. New zones join
	// the migration set in their write TX, so retries need not scan it again.
	Discovered  bool `json:",omitempty"`
	Granular    bool `json:",omitempty"`
	Frozen      bool
	Certificate causal.Certificate
	Snapshots   []Snapshot
	Emitted     bool
	Installed   bool
	// ZonesFrozen is set by the first zone freeze. The zone states themselves
	// are rows (zone_states.go).
	ZonesFrozen bool `json:",omitempty"`
}
type CausalState struct {
	AuthorityCounter uint64 `json:",omitempty"`
	Moving           *causal.Holder
	Root             tree.VNodeDescriptor
	Genesis          causal.Genesis
	// Delta is stored under knowledgeKey and omitted from the control
	// document, which keeps Knowledge = causal.Hash(Delta) instead.
	Delta     causal.TopologyDelta `json:",omitzero"`
	Knowledge causal.Digest        `json:",omitzero"`
	Installed []causal.Token
	Transfers map[string]CausalTransfer
}

// Replica validates the persisted facts. The result is a pure function of
// root, genesis and delta, and validating a whole history costs far more than
// hashing it, so recent results are kept by content and handed out as clones.
// Callers may merge into their clone; it never writes back.
func (s CausalState) Replica() (*causal.TopologyReplica, error) {
	key := causal.Hash(struct {
		Root    tree.VNodeDescriptor
		Genesis causal.Genesis
		Delta   causal.TopologyDelta
	}{s.Root, s.Genesis, s.Delta})
	if replica := validated.get(key); replica != nil {
		return replica.Clone(), nil
	}
	replica, err := causal.NewTopologyReplica(s.Root, s.Genesis)
	if err != nil {
		return nil, err
	}
	if err = replica.Merge(s.Delta); err != nil {
		return nil, err
	}
	validated.put(key, replica.Clone())
	return replica, nil
}

// validated holds the last few replicas by content digest. Several stores in
// one process share it safely: equal content means an equal replica.
var validated replicaMemo

type replicaMemo struct {
	mu     sync.Mutex
	keys   [8]causal.Digest
	values [8]*causal.TopologyReplica
	next   int
}

func (m *replicaMemo) get(key causal.Digest) *causal.TopologyReplica {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, k := range m.keys {
		if k == key && m.values[i] != nil {
			return m.values[i]
		}
	}
	return nil
}

func (m *replicaMemo) put(key causal.Digest, replica *causal.TopologyReplica) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.keys[m.next], m.values[m.next] = key, replica
	m.next = (m.next + 1) % len(m.keys)
}
func (s CausalState) Authority() (*causal.Authority, error) {
	return causal.AuthorityFromDelta(s.Genesis, s.Delta)
}

// readCausalControl contains all authority decisions. Warm-zone discovery is
// independent and does not invalidate permission/knowledge caches.
func readCausalControl(tx *Tx) (CausalState, error) {
	state, _, err := readCausalControlVersion(tx)
	return state, err
}

// readCausalControlVersion also returns the version the state may be cached
// under, nil when it may not: a stored version that is not sha256 of the
// stored document (written by a build without the version key) is never
// trusted, so a cache entry always names the bytes it decoded.
func readCausalControlVersion(tx *Tx) (CausalState, []byte, error) {
	var state CausalState
	version := controlVersion(tx)
	if cached := cachedControl(version); cached != nil {
		state = cached.cloneControl()
	} else {
		controlValueReads.Add(1)
		raw := tx.value(meta(causalKey))
		if raw == nil {
			return state, nil, fmt.Errorf("missing durable field %s", causalKey)
		}
		if err := json.Unmarshal(raw, &state); err != nil {
			return state, nil, err
		}
		if sum := sha256.Sum256(raw); !bytes.Equal(sum[:], version) {
			version = nil
		}
		keepControl(version, state.cloneControl())
	}
	state, err := withKnowledge(tx, state)
	return state, version, err
}

func withKnowledge(tx *Tx, state CausalState) (CausalState, error) {
	if state.Knowledge == (causal.Digest{}) {
		return state, ErrUnsupportedFormat // inline knowledge, before E5b: refused by Open
	}
	if !emptyDelta(state.Delta) {
		return state, fmt.Errorf("control document carries its knowledge twice: %w", ErrConflict)
	}
	delta, err := readKnowledge(tx, state.Knowledge)
	state.Delta = delta
	return state, err
}

// Decoded control documents by their version, sha256 of their bytes (REM-121). The document lists
// every zone of a handoff in flight, about 215 bytes each: 8.6 MB for 40 000
// zones, 100 ms to decode. Every mesh request and every handoff step read it,
// under rowsMu or writeMu; during a split a hundred concurrent decodes of the
// same bytes kept every core busy, and the writer waiting for rowsMu waited
// for CPU. Content-addressed like knowledgeCache, so stores in one process may
// share it; callers get deep copies because they edit what they read.
var controlCache [2]atomic.Pointer[decodedControl]

type decodedControl struct {
	version []byte
	state   CausalState
}

func cachedControl(version []byte) *CausalState {
	if version == nil {
		return nil
	}
	for i := range controlCache {
		if c := controlCache[i].Load(); c != nil && bytes.Equal(c.version, version) {
			return &c.state
		}
	}
	return nil
}

func keepControl(version []byte, state CausalState) {
	if version == nil {
		return
	}
	controlCache[1].Store(controlCache[0].Load())
	controlCache[0].Store(&decodedControl{version: bytes.Clone(version), state: state})
}

// cloneControl copies everything a caller may edit: maps, slices and the
// moving holder. Certificates are immutable values named by their digest.
func (s CausalState) cloneControl() CausalState {
	c := s
	if s.Moving != nil {
		m := *s.Moving
		c.Moving = &m
	}
	c.Delta = s.Delta.Clone()
	c.Installed = slices.Clone(s.Installed)
	if s.Transfers != nil {
		c.Transfers = make(map[string]CausalTransfer, len(s.Transfers))
		for op, t := range s.Transfers {
			t.Certificate.Outputs = slices.Clone(t.Certificate.Outputs)
			t.Certificate.Additional = slices.Clone(t.Certificate.Additional)
			t.Snapshots = slices.Clone(t.Snapshots)
			c.Transfers[op] = t
		}
	}
	return c
}

// writeCausal persists the control document and, when it changed, the
// knowledge. Both are written in the caller's transaction.
func writeCausal(tx *Tx, state CausalState) error {
	_, err := writeCausalDigest(tx, state)
	return err
}

// writeCausalDigest is writeCausal returning the digest of the knowledge.
func writeCausalDigest(tx *Tx, state CausalState) (causal.Digest, error) {
	raw, err := json.Marshal(state.Delta)
	if err != nil {
		return causal.Digest{}, err
	}
	if !bytes.Equal(tx.value(meta(knowledgeKey)), raw) {
		if err := tx.put(meta(knowledgeKey), raw); err != nil {
			return causal.Digest{}, err
		}
	}
	state.Knowledge, state.Delta = sha256.Sum256(raw), causal.TopologyDelta{} // Knowledge = causal.Hash(Delta)
	control, err := json.Marshal(state)
	if err != nil {
		return causal.Digest{}, err
	}
	if err := tx.put(meta(causalKey), control); err != nil {
		return causal.Digest{}, err
	}
	version := sha256.Sum256(control)
	if err := tx.put(meta(controlVersionKey), version[:]); err != nil {
		return causal.Digest{}, err
	}
	// The writer holds the decoded document: readers of this version need not
	// decode it, and do not all decode it at once after the commit. If the
	// transaction aborts, no stored version matches the entry.
	keepControl(version[:], state.cloneControl())
	return state.Knowledge, nil
}

// writeCausalChecked is writeCausal for a transaction that also moved bytes.
func (s *Store) writeCausalChecked(tx *Tx, state CausalState) error {
	if err := writeCausal(tx, state); err != nil {
		return err
	}
	return s.checkCapacity(tx)
}

// Decoded knowledge by digest. It is content-addressed, so stores in one
// process can share it; callers get deep copies because they append to it.
var knowledgeCache [4]atomic.Pointer[decodedKnowledge]

type decodedKnowledge struct {
	digest causal.Digest
	raw    []byte
	delta  causal.TopologyDelta
}

// readKnowledge returns the knowledge the control digest names. The stored
// bytes are always checked against it, on a cache hit by comparison: a
// missing or altered key fails now, not at the next restart.
func readKnowledge(tx *Tx, digest causal.Digest) (causal.TopologyDelta, error) {
	raw := tx.value(meta(knowledgeKey))
	for i := range knowledgeCache {
		if cached := knowledgeCache[i].Load(); cached != nil && cached.digest == digest && bytes.Equal(cached.raw, raw) {
			return cached.delta.Clone(), nil
		}
	}
	if raw == nil || causal.Digest(sha256.Sum256(raw)) != digest {
		return causal.TopologyDelta{}, fmt.Errorf("stored knowledge does not match its control digest: %w", ErrConflict)
	}
	var delta causal.TopologyDelta
	if err := json.Unmarshal(raw, &delta); err != nil {
		return delta, err
	}
	for i := len(knowledgeCache) - 1; i > 0; i-- {
		knowledgeCache[i].Store(knowledgeCache[i-1].Load())
	}
	knowledgeCache[0].Store(&decodedKnowledge{digest: digest, raw: bytes.Clone(raw), delta: delta.Clone()})
	return delta, nil
}

func emptyDelta(d causal.TopologyDelta) bool {
	return d.Checkpoint == nil && len(d.Skipped) == 0 && len(d.Intents) == 0 && len(d.Placements) == 0 && len(d.Activations) == 0 &&
		len(d.Certificates) == 0 && len(d.ZoneTransfers) == 0 && len(d.Retirements) == 0
}
func readCausal(tx *Tx) (CausalState, error) {
	return readCausalControl(tx)
}
func (s *Store) CausalState() (CausalState, error) { return read(s, readCausal) }
func (s *Store) CausalHolder(host string) (causal.Holder, error) {
	id, err := s.Identity()
	return causal.Holder{VNode: s.node, Host: host, Storage: id}, err
}

// InitCausal pins the genesis on an empty disk. Learning an existing root never
// makes a new disk writable.
func (s *Store) InitCausal(root tree.VNodeDescriptor, genesis causal.Genesis) error {
	return s.initCausal(root, genesis, false)
}

// InitCausalReceiver is used only for an explicit host move. It installs no root
// authority, even when the incoming vnode is the original genesis vnode.
func (s *Store) InitCausalReceiver(root tree.VNodeDescriptor, genesis causal.Genesis) error {
	return s.initCausal(root, genesis, true)
}
func (s *Store) initCausal(root tree.VNodeDescriptor, genesis causal.Genesis, shadow bool) error {
	return s.update(func(tx *Tx) error {
		if tx.value(meta(causalKey)) != nil {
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
				if !allInstalled(old) {
					return ErrNotReady
				}
				old.Moving = nil
				return writeCausal(tx, old)
			}
			return nil
		}
		populated, err := hasZones(tx)
		if err != nil {
			return err
		}
		if tx.value(meta(viewKey)) != nil || populated || tx.any(key(liveBucket)) {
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
		if err := tx.putJSON(meta(viewKey), encodeView(replica.Current())); err != nil {
			return err
		}
		return writeCausal(tx, state)
	})
}

// deltaDigests are the content identities of every fact of a delta but its
// zone transfers, which deltaKnown asks of the replica.
func deltaDigests(delta causal.TopologyDelta) []causal.Digest {
	var out []causal.Digest
	for _, r := range delta.Retirements {
		out = append(out, r.Digest())
	}
	for _, intent := range delta.Intents {
		out = append(out, intent.Digest())
	}
	for _, record := range delta.Activations {
		out = append(out, causal.Hash(record))
	}
	for _, record := range delta.Placements {
		out = append(out, causal.Hash(record))
	}
	for _, certificate := range delta.Certificates {
		if certificate.Op.Actor == "" {
			out = append(out, certificate.Digest())
		}
	}
	return out
}

// deltaKnown checks exact content identities in an immutable validated
// snapshot. Zone transfers are asked of the replica: completed ones are
// compacted out of its delta (E5) and stay known there.
func deltaKnown(cached *causalSnapshot, delta causal.TopologyDelta) bool {
	if delta.Checkpoint != nil || len(delta.Skipped) > 0 {
		return cached.replica.KnowsDelta(delta)
	}
	for _, d := range deltaDigests(delta) {
		if !cached.known[d] {
			return false
		}
	}
	for _, c := range delta.Certificates {
		if c.Op.Actor != "" && !cached.replica.KnowsDelta(causal.TopologyDelta{Certificates: []causal.Certificate{c}}) {
			return false
		}
	}
	for _, transfer := range delta.ZoneTransfers {
		if !cached.replica.KnowsZoneTransfer(transfer) {
			return false
		}
	}
	return true
}

var (
	errKnowledgeAlreadyMerged = errors.New("causal knowledge already merged")
	errCausalStale            = errors.New("causal state changed during optimistic merge")
)

func (s *Store) MergeCausal(delta causal.TopologyDelta) error {
	// Knowledge only grows: known in the last commit is known for good. Most
	// piggybacked bundles are, and they need not wait for a write's fsync.
	if cached := s.committedCausal(); cached != nil && deltaKnown(cached, delta) {
		return nil
	}
	// Serialize concurrent topology merges outside writeMu so N distinct deltas
	// do not cause O(N^2) stale retries while keeping writeMu free for writes.
	s.mergeMu.Lock()
	defer s.mergeMu.Unlock()
	if cached := s.committedCausal(); cached != nil && deltaKnown(cached, delta) {
		return nil
	}
	for {
		var (
			cached *causalSnapshot
			merged causal.TopologyDelta
		)
		err := s.view(func(tx *Tx) error {
			var err error
			cached, err = s.causalSnapshot(tx)
			if err != nil {
				return err
			}
			if deltaKnown(cached, delta) {
				return errKnowledgeAlreadyMerged
			}
			merged = delta
			merged.ZoneTransfers, err = withCitedZoneTransfers(tx, merged)
			return err
		})
		if errors.Is(err, errKnowledgeAlreadyMerged) {
			return nil
		}
		if err != nil {
			return err
		}

		// Perform the expensive proof-graph rebuild, structural validation,
		// canonical closure, and view encoding OUTSIDE s.writeMu so live write
		// batches keep committing without stalling behind multi-second merges.
		replica, err := cached.state.Replica()
		if err != nil {
			return err
		}
		if err := replica.Merge(merged); err != nil {
			return err
		}
		next := replica.DeltaSince(nil)
		// Historical point proofs covered by a completed certificate can be valid
		// without adding any persisted fact. Validate them, then avoid a rewrite,
		// cache invalidation and fsync if the canonical closure is unchanged.
		if causal.Hash(next) == cached.inputDigest {
			return nil
		}
		viewJSON, err := json.Marshal(encodeView(replica.Current()))
		if err != nil {
			return err
		}

		// Commit under writeMu only if the base causal delta has not changed;
		// preserve any concurrent local transfer/install state on cur.state.
		err = s.update(func(tx *Tx) error {
			cur, err := s.causalSnapshot(tx)
			if err != nil {
				return err
			}
			if deltaKnown(cur, delta) {
				return errKnowledgeAlreadyMerged
			}
			if cur.inputDigest != cached.inputDigest || cur.state.Root != cached.state.Root || cur.state.Genesis != cached.state.Genesis {
				return errCausalStale
			}
			state := cur.state
			state.Delta = next
			if err := tx.put(meta(viewKey), viewJSON); err != nil {
				return err
			}
			digest, err := writeCausalDigest(tx, state)
			if err != nil {
				return err
			}
			// Publish the already-validated replica so readers of this version
			// do not re-validate the history.
			s.causalFacts.Store(newCausalKnowledge(s.node, state.Root, state.Genesis, digest, replica))
			return nil
		})
		if errors.Is(err, errKnowledgeAlreadyMerged) {
			return nil
		}
		if errors.Is(err, errCausalStale) {
			continue
		}
		return err
	}
}

func installedToken(state CausalState, token causal.Token) bool {
	return slices.Contains(state.Installed, token)
}

// PrepareCausal freezes only the selected region and captures its final bytes in
// that same disk transaction. Other authority tokens remain independently live.
func (s *Store) PrepareCausal(operation string, token causal.Token, target causal.Holder, region tree.Region) (CausalTransfer, error) {
	return s.captureCausal(operation, token, target, region, true)
}
func (s *Store) CaptureCausal(operation string, token causal.Token, target causal.Holder, region tree.Region) (CausalTransfer, error) {
	return s.captureCausal(operation, token, target, region, false)
}
func (s *Store) captureCausal(operation string, token causal.Token, target causal.Holder, region tree.Region, freeze bool) (CausalTransfer, error) {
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
		err := s.view(func(tx *Tx) error {
			var err error
			warm, warmBarrier, err = s.scanRegion(tx, region)
			return err
		})
		if err != nil {
			return result, err
		}
		// Warm snapshots are detached advisory copy input. Canonical sorting
		// and hashing cannot authorize a flip, so do that work off the writer.
		warmDigest = inventoryDigest(warm)
	}
	err := s.updateCausal(func(tx *Tx, state CausalState) error {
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
		dot := state.Transfers[operation].Certificate.Op
		if dot.Actor == "" {
			state.AuthorityCounter++
			dot = causal.Dot{Actor: storageID(tx), Sequence: state.AuthorityCounter}
		}
		result.Certificate = causal.Certificate{Op: dot, Cluster: s.cluster, Operation: operation, Previous: token, From: grant.Holder, Outputs: outputs}
		if freeze {
			// The final inventory and its fence remain one atomic write TX.
			result.Snapshots, result.Certificate.Barrier, err = s.scanRegion(tx, region)
			if err != nil {
				return err
			}
			NormalizeSnapshots(result.Snapshots)
			seals, err := sealsOf(result.Snapshots)
			if err != nil {
				return err
			}
			result.Certificate.DataDigest = regionDigest(seals)
		} else {
			result.Snapshots, result.Certificate.Barrier, result.Certificate.DataDigest = warm, warmBarrier, warmDigest
		}
		for _, snap := range result.Snapshots {
			st, ok, err := zoneStateOf(tx, state, operation, snap.Zone)
			if err != nil {
				return err
			}
			if ok && (st.Frozen || !freeze) {
				continue // a refreshed warm capture rewrites nothing
			}
			st.Zone, st.Frozen = snap.Zone, st.Frozen || freeze
			if err := putZoneState(tx, operation, st); err != nil {
				return err
			}
		}
		stored := result
		stored.ZonesFrozen = state.Transfers[operation].ZonesFrozen
		if freeze {
			if err := storeTransfer(tx, &state, operation, stored); err != nil {
				return err
			}
		} else {
			// A restarted warm copy refreshes its boundary; persisting the
			// provisional snapshots would only cost a region-sized write.
			// Per-zone frozen snapshots may already exist after an interrupted
			// warm handoff. They define immutable sequence barriers and must
			// survive this metadata refresh.
			stored.Snapshots = nil
			state.Transfers[operation] = stored
		}
		return s.writeCausalChecked(tx, state)
	})
	return result, err
}

// transferOutputs validates that this disk may hand region out of token and
// returns the consumed grant with the certificate outputs.
func (s *Store) transferOutputs(tx *Tx, state CausalState, operation string, token causal.Token, target causal.Holder, region tree.Region) (causal.Grant, []causal.Grant, error) {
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
	if !installedToken(state, token) || !s.localHolder(tx, grant.Holder) {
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
func (s *Store) scanRegion(tx *Tx, region tree.Region) ([]Snapshot, uint64, error) {
	var snapshots []Snapshot
	var barrier uint64
	inside := func(z tree.ZoneKey) (bool, error) { return region.Contains(z.ID), nil }
	err := s.eachZone(context.Background(), tx, nil, rowsWithPayloads, inside, func(z tree.ZoneKey, rows []*row) error {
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
func (s *Store) dropLiveZone(tx *Tx, zone []byte) error {
	z, err := zoneFromBytes(zone)
	if err != nil {
		return err
	}
	if err := tx.dropZone(z); err != nil {
		return err
	}
	return tx.drop(key(historyBucket, zone))
}

// zoneFromBytes reads a stored zone key: collection NUL location.
func zoneFromBytes(key []byte) (tree.ZoneKey, error) {
	collection, location, ok := bytes.Cut(key, []byte{0})
	if !ok {
		return tree.ZoneKey{}, ErrConflict
	}
	return tree.NewZoneKey(string(collection), string(location))
}

// StageCausal reserves data and replay receipts before a donor emits authority.
// Installed zone proofs are scanned in bounded read pages and hashed outside
// any store lock so live writes on the receiver never stall behind closure.
func (s *Store) StageCausal(transfer CausalTransfer) error {
	c := transfer.Certificate
	if done, e := s.transferReplay(nil, c); done || e != nil {
		return e
	}
	for range 4 {
		var done bool
		if err := s.view(func(tx *Tx) error {
			cached, err := s.causalSnapshot(tx)
			if err != nil {
				return err
			}
			if receiverClosed(tx, cached.state) {
				if old, ok := cached.state.Transfers[c.Operation]; ok && old.Installed && old.Certificate.Digest() == c.Digest() {
					done = true
					return nil
				}
				return ErrReceiverClosed
			}
			if old, ok := cached.state.Transfers[c.Operation]; ok && old.Frozen && old.Certificate.Digest() == c.Digest() {
				done = true
				return nil
			}
			return nil
		}); err != nil || done {
			return err
		}
		digest, ver, err := s.receivedRegionDigestPaged(c.Operation, transfer.Snapshots)
		if errors.Is(err, errZoneStatesChanged) {
			continue
		}
		if err != nil {
			return err
		}
		err = s.updateCausal(func(tx *Tx, state CausalState) error {
			if done, e := s.transferReplay(tx, c); done || e != nil {
				return e
			}
			if receiverClosed(tx, state) {
				if old, ok := state.Transfers[c.Operation]; ok && old.Installed && old.Certificate.Digest() == c.Digest() {
					return nil
				}
				return ErrReceiverClosed
			}
			if old, ok := state.Transfers[c.Operation]; ok && old.Frozen && old.Certificate.Digest() == c.Digest() {
				return nil // a replay: this certificate was checked and staged already
			}
			if zoneStatesVersion(tx, c.Operation) != ver {
				return errZoneStatesChanged
			}
			authority, err := state.Authority()
			if err != nil {
				return err
			}
			if !transfer.Frozen || len(c.Outputs) == 0 || !s.localHolder(tx, c.Outputs[0].Holder) || digest != c.DataDigest {
				return ErrConflict
			}
			if err := authority.Add(c); err != nil {
				return err
			}
			if old, ok := state.Transfers[c.Operation]; ok {
				if old.Certificate.Operation != "" {
					if !sameReservation(old.Certificate, c) || old.Frozen && old.Certificate.Digest() != c.Digest() {
						return ErrConflict
					}
					if old.Frozen {
						return nil
					}
				}
			}
			for _, snap := range transfer.Snapshots {
				actual, err := tree.NewZoneKey(snap.Zone.Collection, snap.Zone.Location)
				if err != nil || actual != snap.Zone {
					return ErrConflict
				}
				if !covers(c, snap.Zone.ID) {
					return ErrConflict
				}
				if _, _, err := stageOnce(tx, c.Operation, c.From.VNode, snap); err != nil {
					return err
				}
				if err := certifySnapshot(tx, c.Operation, c.From.VNode, snap); err != nil {
					return err
				}
			}
			staged := transfer
			staged.Emitted = false
			staged.Installed = false
			staged.ZonesFrozen = false // the sender's, not this disk's
			if err := storeTransfer(tx, &state, c.Operation, staged); err != nil {
				return err
			}
			return s.writeCausalChecked(tx, state)
		})
		if errors.Is(err, errZoneStatesChanged) {
			continue
		}
		return err
	}
	return ErrNotReady
}

// EmitCausal is the irreversible point. The disk consumes the parent before the
// certificate leaves the sender; retries return the same successor after restart.
func (s *Store) EmitCausal(operation string) (causal.Certificate, error) {
	var result causal.Certificate
	for range 4 {
		var alreadyEmitted bool
		if err := s.view(func(tx *Tx) error {
			cached, err := s.causalSnapshot(tx)
			if err != nil {
				return err
			}
			transfer, ok := cached.state.Transfers[operation]
			if !ok || !transfer.Frozen {
				return ErrNotReady
			}
			result = transfer.Certificate
			if result.From.VNode != s.node {
				return ErrNotOwner
			}
			alreadyEmitted = transfer.Emitted
			return nil
		}); err != nil || alreadyEmitted {
			return result, err
		}
		var pending *ZoneState
		ver, err := s.eachZoneStatePaged(operation, func(_ *Tx, _ CausalState, st ZoneState) (bool, error) {
			if !st.Transferred {
				cp := st
				pending = &cp
				return false, nil
			}
			return true, nil
		})
		if errors.Is(err, errZoneStatesChanged) {
			continue
		}
		if err != nil {
			return result, err
		}
		if pending != nil {
			return result, fmt.Errorf("%w: zone %s/%s not TRANSFERRED", ErrNotReady, pending.Zone.Collection, pending.Zone.Location)
		}
		err = s.updateCausal(func(tx *Tx, state CausalState) error {
			transfer, ok := state.Transfers[operation]
			if !ok {
				return ErrNotReady
			}
			result = transfer.Certificate
			if !transfer.Frozen {
				return ErrNotReady
			}
			if result.From.VNode != s.node {
				return ErrNotOwner
			}
			if transfer.Emitted {
				return nil
			}
			if zoneStatesVersion(tx, operation) != ver {
				return errZoneStatesChanged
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
			// The operation's per-zone rows override nothing once it is closed
			// (zoneHolder); CollectTransferred drops them in batches.
			for i, grant := range result.Outputs {
				if grant.Holder == result.From {
					state.Installed = append(state.Installed, causal.Token{Certificate: result.Digest(), Index: i})
				}
			}
			cached, err := s.causalSnapshot(tx)
			if err != nil {
				return err
			}
			_, placement, _ := cached.replica.Placement(result.Outputs[0].Holder.VNode)
			if err := replaceReadDelegation(tx, result.Outputs[0].Region, &result.Outputs[0].Holder, placement); err != nil {
				return err
			}
			transfer.Emitted = true
			state.Transfers[operation] = transfer
			return writeCausal(tx, state)
		})
		if errors.Is(err, errZoneStatesChanged) {
			continue
		}
		return result, err
	}
	return result, ErrNotReady
}

// InstallCausal mounts certified bytes, replay receipts and authority atomically.
// Gossip alone never calls this method or installs writable grants.
func (s *Store) InstallCausal(c causal.Certificate) error {
	err := s.updateCausal(func(tx *Tx, state CausalState) error {
		if done, e := s.transferReplay(tx, c); done || e != nil {
			return e
		}
		transfer, ok, err := loadTransfer(tx, state, c.Operation)
		if err != nil {
			return err
		}
		if !ok || !transfer.Frozen || transfer.Certificate.Digest() != c.Digest() {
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
		if !authority.IsLive(causal.Token{Certificate: c.Digest(), Index: 0}) {
			return ErrConflict
		}

		if !s.localHolder(tx, c.Outputs[0].Holder) {
			return ErrNotOwner
		}
		already := map[string]bool{}
		for _, snap := range transfer.Snapshots {
			st, _, err := zoneStateOf(tx, state, c.Operation, snap.Zone)
			if err != nil {
				return err
			}
			already[sealKey(snap.Zone)] = st.Installed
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
		var receipts []Receipt
		for _, snap := range transfer.Snapshots {
			if already[sealKey(snap.Zone)] {
				continue
			}
			seal, err := snap.Seal()
			if err != nil {
				return err
			}
			receipts = append(receipts, Receipt{Source: c.From.VNode, Target: s.node, Seal: seal})
		}
		for _, receipt := range receipts {
			if err := s.installStagedZone(tx, c.Operation, receipt); err != nil {
				return err
			}
		}
		// The reservation row goes now; the staged copies go in batches after
		// the commit (compactStaging): dropping them here put every staged row
		// of the region in this transaction, 300 000 rows for a 75 000-zone
		// split, and every reader of the store waited for it.
		if err := tx.del(stagingRows(c.Operation)); err != nil {
			return err
		}
		if err := replaceReadDelegation(tx, c.Outputs[0].Region, nil, causal.Digest{}); err != nil {
			return err
		}
		state.Delta.Certificates = append(state.Delta.Certificates, c)
		state.Installed = append(state.Installed, causal.Token{Certificate: c.Digest(), Index: 0})
		transfer.Installed = true
		transfer.Snapshots = nil
		// The per-zone rows go in batches after the commit (CollectTransferred):
		// in this transaction they cost O(zones moved), past the mesh timeout
		// for a 100 000-zone split.
		transfer.ZonesFrozen = false
		state.Transfers[c.Operation] = transfer
		if err := dropTransferSnapshots(tx, c.Operation); err != nil {
			return err
		}
		return s.writeCausalChecked(tx, state)
	})
	if err == nil {
		s.background.Add(1)
		go func() {
			defer s.background.Done()
			_ = s.compactZoneRows(c.Operation)
		}()
	}
	return err
}

// CompleteCausal is called only after the receiver's durable install response.
// The certificate remains forever as a forwarding fence; source bytes may go.
// The decision is one short transaction; the transferred zones are then
// collected in bounded batches so the writer lock is never held for a whole
// region. The frozen inventory doubles as the durable work list, so a restart
// resumes collection through CollectTransferred.
func (s *Store) CompleteCausal(operation string) error {
	err := s.updateCausal(func(tx *Tx, state CausalState) error {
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
		return writeCausal(tx, state)
	})
	if err != nil {
		return err
	}
	// Collection is off the join's critical path: the receiver's activation
	// waits for every donor to complete, and a region has no writer until then.
	s.background.Add(1)
	go func() {
		defer s.background.Done()
		if gate := s.collectGate.Load(); gate != nil {
			<-*gate
		}
		_ = s.CollectTransferred(operation)
	}()
	return nil
}

// HoldBackgroundCollectionForTest makes the collection CompleteCausal starts
// wait until release is called, so a test can read while a transfer's source
// bytes are still on disk. Collection on maintenance ticks is not held.
func (s *Store) HoldBackgroundCollectionForTest() (release func()) {
	gate := make(chan struct{})
	s.collectGate.Store(&gate)
	var once sync.Once
	return func() { once.Do(func() { close(gate) }) }
}

// AbortCausal rolls back an outgoing transfer when no authority has ever left
// this disk (neither the region certificate nor any per-zone transfer has been
// emitted). Used when the target closed for a cold fold or retired before any
// proof left the donor, preventing an un-emitted transfer from staying open
// and frozen forever.
func (s *Store) AbortCausal(operation string) error {
	for range 4 {
		var done bool
		if err := s.view(func(tx *Tx) error {
			cached, err := s.causalSnapshot(tx)
			if err != nil {
				return err
			}
			transfer, ok := cached.state.Transfers[operation]
			if !ok || transfer.Installed {
				done = true
				return nil
			}
			if transfer.Certificate.From.VNode != s.node {
				return ErrNotOwner
			}
			if transfer.Emitted {
				return ErrConflict
			}
			return nil
		}); err != nil || done {
			return err
		}
		var anyTransferred bool
		ver, err := s.eachZoneStatePaged(operation, func(_ *Tx, _ CausalState, st ZoneState) (bool, error) {
			if st.Transferred {
				anyTransferred = true
				return false, nil
			}
			return true, nil
		})
		if errors.Is(err, errZoneStatesChanged) {
			continue
		}
		if err != nil {
			return err
		}
		if anyTransferred {
			return ErrConflict
		}
		err = s.updateCausal(func(tx *Tx, state CausalState) error {
			transfer, ok := state.Transfers[operation]
			if !ok || transfer.Installed {
				return nil
			}
			if transfer.Certificate.From.VNode != s.node {
				return ErrNotOwner
			}
			if transfer.Emitted {
				return ErrConflict
			}
			if zoneStatesVersion(tx, operation) != ver {
				return errZoneStatesChanged
			}
			if err := dropTransferSnapshots(tx, operation); err != nil {
				return err
			}
			if transfer.Certificate.Op.Actor != "" {
				state.Delta.Skipped = append(state.Delta.Skipped, transfer.Certificate.Op)
			}
			delete(state.Transfers, operation)
			return s.writeCausalChecked(tx, state)
		})
		if errors.Is(err, errZoneStatesChanged) {
			continue
		}
		if err != nil {
			return err
		}
		_ = s.compactZoneRows(operation)
		return nil
	}
	return ErrNotReady
}

// compactTransfer drops the per-zone states of a finished outgoing transfer
// once its residual bytes are collected. They served the migration only: the
// consumed token refuses writes, and the record keeps the certificate for
// replay. Kept, they grew the control document with every handoff ever made.
func compactTransfer(tx *Tx, state CausalState, operation string) error {
	transfer := state.Transfers[operation]
	if !transfer.ZonesFrozen {
		return nil
	}
	transfer.ZonesFrozen = false
	state.Transfers[operation] = transfer
	return writeCausal(tx, state)
}

// collectBatchZones bounds one collection transaction so the exclusive rows
// lock stays brief (matching compactBatchZones).
const collectBatchZones = 256

// CollectTransferred releases the source bytes of an installed transfer in
// batches, skipping zones a later installed descendant grant owns again. It
// is idempotent and safe to call after a restart.
func (s *Store) CollectTransferred(operation string) error {
	// Resume asks again for every installed transfer on each maintenance tick.
	// Without staged bytes both branches change nothing, so check under the
	// shared lock first to avoid empty write commits on an idle node.
	if err := s.compactStaging(operation); err != nil {
		return err
	}
	work := transferRows(operation)
	from := ""
	for {
		var paths []string
		if err := s.view(func(tx *Tx) error {
			return tx.each(work, from, func(path string, _ []byte) bool {
				if path == from {
					return true
				}
				paths = append(paths, path)
				return len(paths) < collectBatchZones
			})
		}); err != nil {
			return err
		}
		if len(paths) == 0 {
			break
		}
		from = paths[len(paths)-1]
		if err := s.collectBatch(operation, paths, false); err != nil {
			return err
		}
		if len(paths) < collectBatchZones {
			break
		}
	}
	// Whether the transfer still needs its final step is read from the
	// durable state, not from this call: a restart between the last batch
	// and this step, or a version that skipped it, is repaired here. An idle
	// node only reads.
	var finish bool
	if err := s.view(func(tx *Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		finish = collectUnfinished(state, s.node, operation)
		return nil
	}); err != nil {
		return err
	}
	if finish {
		if err := s.collectBatch(operation, nil, true); err != nil {
			return err
		}
	}
	return s.compactZoneRows(operation)
}

// collectUnfinished reports whether an installed outgoing transfer of this
// node still holds what the final collection step clears (compactTransfer).
func collectUnfinished(state CausalState, node, operation string) bool {
	t, ok := state.Transfers[operation]
	return ok && t.Installed && t.Certificate.From.VNode == node && t.ZonesFrozen
}

func (s *Store) collectBatch(operation string, paths []string, last bool) error {
	return s.updateCausal(func(tx *Tx, state CausalState) error {
		transfer, ok := state.Transfers[operation]
		if !ok || !transfer.Installed || transfer.Certificate.From.VNode != s.node {
			return dropTransferSnapshots(tx, operation)
		}
		work := transferRows(operation)
		// The bytes stay when this disk holds the zone again now, however the
		// authority came back (a return, a cold fold, a rebalance): a token
		// chain through this transfer is not the only way back.
		snapshot, err := s.causalSnapshot(tx)
		if err != nil {
			return err
		}
		for _, path := range paths {
			zone := unescape(path[len(work):])
			z, err := zoneFromBytes(zone)
			if err != nil {
				return err
			}
			// zoneHolder, not the knowledge alone: a zone this disk got back
			// through an open transfer is in its local rows only (XFER-KEYS-1),
			// and the knowledge still names its previous holder. Reading only
			// the knowledge dropped bytes just installed (REM-123).
			holder, _, err := zoneHolder(tx, snapshot.state, snapshot.replica, z)
			if keep := err == nil && holder.VNode == s.node && holder.Storage == snapshot.storageID; !keep {
				if err := s.dropLiveZone(tx, zone); err != nil {
					return err
				}
			}
			if err := tx.del(path); err != nil {
				return err
			}
		}
		if last {
			if err := dropTransferSnapshots(tx, operation); err != nil {
				return err
			}
			if err := compactTransfer(tx, state, operation); err != nil {
				return err
			}
		}
		return s.checkCapacity(tx)
	})
}

// CausalInventory refuses a partial cross-node read while local transfers are
// unresolved. Stable snapshots are read under the same Bolt transaction.
func (s *Store) CausalInventory() ([]Snapshot, error) { return s.causalInventory(nil) }

func (s *Store) CausalInitialized() (bool, error) {
	return read(s, func(tx *Tx) (bool, error) { return tx.value(meta(causalKey)) != nil, nil })
}

func (s *Store) BeginCausalMove(target causal.Holder) error {
	return s.updateCausal(func(tx *Tx, state CausalState) error {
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
		if pendingCausal(state, tx) {
			return ErrNotReady
		}
		state.Moving = &target
		return writeCausal(tx, state)
	})
}

// PublishCausalMove persists the sole placement successor on the old holder's
// disk. Every token in the current XOR cell must already be delivered.
func (s *Store) PublishCausalMove() (causal.PlacementRecord, error) {
	var move causal.PlacementRecord
	err := s.updateCausal(func(tx *Tx, state CausalState) error {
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
		return writeCausal(tx, state)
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
	if done, e := s.transferReplay(nil, c); e != nil {
		return nil, e
	} else if done {
		return map[string]uint64{}, nil
	}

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
	// An offer whose bytes are not the certified ones is still warm copy
	// input, but never empty and never outside the region.
	inside := coversAll(c, offer.Snapshots)
	if causal.Hash(offer.Snapshots) != c.DataDigest && (len(offer.Snapshots) == 0 || !inside) {
		return nil, ErrConflict
	}
	if err := authority.Add(c); err != nil {
		return nil, err
	}
	if !inside {
		return nil, ErrConflict
	}
	progress := map[string]uint64{}
	err = s.updateCausal(func(tx *Tx, current CausalState) error {
		if done, e := s.transferReplay(tx, c); done || e != nil {
			return e
		}
		if receiverClosed(tx, current) {
			return ErrReceiverClosed
		}
		// Recheck this immutable parent, not the entire knowledge version:
		// unrelated concurrent membership/authority facts do not cancel admission.
		cached, err := s.causalSnapshot(tx)
		if err != nil {
			return err
		}
		live, _ := cached.replica.AuthorityStatus(c.Previous, c.Op)
		parent, err := cached.replica.Grant(c.Previous)
		if err != nil || !live || parent.Holder != c.From {
			return ErrConflict
		}
		old := current.Transfers[c.Operation]
		if old.Certificate.Operation != "" && !sameReservation(old.Certificate, c) {
			return ErrConflict
		}
		if old.Certificate.Operation == "" {
			if current.Transfers == nil {
				current.Transfers = map[string]CausalTransfer{}
			}
			old.Certificate = c
			old.Granular = offer.Granular
			current.Transfers[c.Operation] = old
			if err := writeCausal(tx, current); err != nil {
				return err
			}
		}
		return s.prepareSnapshots(tx, c.Operation, c.From.VNode, offer.Snapshots, progress)
	})
	return progress, err
}
