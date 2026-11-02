package cluster

import (
	"bytes"
	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
	"sync"
)

// The cache is keyed by the exact persisted control bytes, not a wall clock or
// routing generation. A rolled-back transaction can never make a cache entry
// match different durable fences. Cached objects are not exposed for mutation.
type causalSnapshot struct {
	*causalKnowledge
	authorityDigest     causal.Digest
	authorityDigestOnce sync.Once
	stats               RoutingStats
	statsOnce           sync.Once
	raw                 []byte
	state               CausalState
	storageID           string
}

// Certified knowledge is independent of this disk's local staging, fences and
// installed bytes. It can be shared only when root, genesis and delta content
// match. Reusing it never reuses the local permission-to-write decision.
type causalKnowledge struct {
	root             protocol.VNodeDescriptor
	genesis          causal.Genesis
	inputDigest      causal.Digest
	membershipDigest causal.Digest
	view             *protocol.View
	known            map[causal.Digest]bool
	authority        *causal.Authority
	replica          *causal.TopologyReplica
	selfActive       bool
	selfPlacement    causal.Holder
	placementErr     error
}

func (s *DataStore) cachedCausal(raw []byte) *causalSnapshot {
	for _, cached := range []*causalSnapshot{s.causalCache.Load(), s.causalPrevious.Load()} {
		if cached != nil && bytes.Equal(cached.raw, raw) {
			return cached
		}
	}
	return nil
}

func (s *DataStore) causalSnapshot(tx *bolt.Tx) (*causalSnapshot, error) {
	raw := tx.Bucket(metaBucket).Get(causalKey)
	if cached := s.cachedCausal(raw); cached != nil {
		return cached, nil
	}
	// A control change must not make every concurrent reader reconstruct the
	// same proof graph. This lock covers pure decoding/validation only, never
	// another database transaction or a network call.
	s.causalCacheMu.Lock()
	defer s.causalCacheMu.Unlock()
	if cached := s.cachedCausal(raw); cached != nil {
		return cached, nil
	}
	state, err := readCausal(tx)
	if err != nil {
		return nil, err
	}
	facts, err := s.causalKnowledge(state)
	if err != nil {
		return nil, err
	}
	cached := &causalSnapshot{causalKnowledge: facts, raw: bytes.Clone(raw), state: state}
	cached.storageID = string(tx.Bucket(metaBucket).Get([]byte("storage-id")))
	// Two exact-byte snapshots let overlapping old/new Bolt readers coexist.
	// Transaction IDs are deliberately not cache identities: rollback reuses
	// IDs, and neither an uncommitted fence nor its absence may leak across it.
	s.causalPrevious.Store(s.causalCache.Load())
	s.causalCache.Store(cached)
	return cached, nil
}

// Called under causalCacheMu: cache-miss reconstruction is single-flight.
func (s *DataStore) causalKnowledge(state CausalState) (*causalKnowledge, error) {
	digest := causal.Hash(state.Delta)
	if known := s.causalFacts.Load(); known != nil && known.root == state.Root && known.genesis == state.Genesis && known.inputDigest == digest {
		return known, nil
	}
	authority, err := state.Authority()
	if err != nil {
		return nil, err
	}
	replica, err := state.Replica()
	if err != nil {
		return nil, err
	}
	cached := &causalKnowledge{root: state.Root, genesis: state.Genesis, inputDigest: digest, authority: authority, replica: replica}
	view := replica.Current()
	cached.view = view
	cached.selfActive = view.HasName(s.node)
	cached.membershipDigest = causal.Digest(view.Digest)
	cached.selfPlacement, _, cached.placementErr = replica.Placement(s.node)
	cached.known = map[causal.Digest]bool{}
	delta := replica.DeltaSince(nil)
	for _, r := range delta.Retirements {
		cached.known[r.Digest()] = true
	}
	for _, intent := range delta.Intents {
		cached.known[intent.Digest()] = true
	}
	for _, record := range delta.Activations {
		cached.known[causal.Hash(record)] = true
	}
	for _, record := range delta.Placements {
		cached.known[causal.Hash(record)] = true
	}
	for _, certificate := range delta.Certificates {
		cached.known[certificate.Digest()] = true
	}
	for _, transfer := range delta.ZoneTransfers {
		cached.known[transfer.Digest()] = true
	}
	s.causalFacts.Store(cached)
	return cached, nil
}
