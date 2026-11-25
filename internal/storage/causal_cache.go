package storage

import (
	"bytes"
	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
)

type membershipSnapshot struct {
	root       tree.VNodeDescriptor
	genesis    causal.Genesis
	digest     causal.Digest
	membership *causal.Membership
}

func (s *Store) pureMembership(state CausalState) (*causal.Membership, error) {
	for i := range s.membershipSnapshots {
		if c := s.membershipSnapshots[i].Load(); c != nil && c.root == state.Root && c.genesis == state.Genesis && c.digest == state.MembershipDigest {
			return c.membership, nil
		}
	}
	m, e := state.MembershipReplica()
	if e != nil {
		return nil, e
	}
	for i := len(s.membershipSnapshots) - 1; i > 0; i-- {
		s.membershipSnapshots[i].Store(s.membershipSnapshots[i-1].Load())
	}
	s.membershipSnapshots[0].Store(&membershipSnapshot{state.Root, state.Genesis, state.MembershipDigest, m})
	return m, nil
}

type causalSnapshot struct {
	version                                      []byte
	state                                        CausalState
	storageID                                    string
	membership                                   *causal.Membership
	view                                         *tree.View
	membershipDigest, routingDigest, inputDigest causal.Digest
}

// The cache key is the exact durable control version, never a routing epoch.
func (s *Store) cachedCausal(version []byte) *causalSnapshot {
	if version == nil {
		return nil
	}
	for _, c := range []*causalSnapshot{s.causalCache.Load(), s.causalPrevious.Load()} {
		if c != nil && bytes.Equal(c.version, version) {
			return c
		}
	}
	return nil
}
func (s *Store) committedCausal() *causalSnapshot {
	var c *causalSnapshot
	_ = s.peek(func(tx *Tx) error { c = s.cachedCausal(controlVersion(tx)); return nil })
	return c
}
func (s *Store) causalSnapshot(tx *Tx) (*causalSnapshot, error) {
	if c := s.cachedCausal(controlVersion(tx)); c != nil {
		return c, nil
	}
	s.causalCacheMu.Lock()
	defer s.causalCacheMu.Unlock()
	if c := s.cachedCausal(controlVersion(tx)); c != nil {
		return c, nil
	}
	state, v, e := readCausalControlVersion(tx)
	if e != nil {
		return nil, e
	}
	m, e := s.pureMembership(state)
	if e != nil {
		return nil, e
	}
	view := m.Current()
	c := &causalSnapshot{version: bytes.Clone(v), state: state, storageID: storageID(tx), membership: m, view: view, membershipDigest: causal.Digest(view.Digest), routingDigest: m.Digest(), inputDigest: state.MembershipDigest}
	s.causalPrevious.Store(s.causalCache.Load())
	s.causalCache.Store(c)
	return c, nil
}
