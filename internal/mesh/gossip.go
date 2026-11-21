package mesh

import (
	"bytes"
	"encoding/binary"
	"sort"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/metrics"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// GossipMember is one current holder as this replica sees it.
type GossipMember struct {
	ID   tree.ID
	Host string
}

// GossipPeers picks one round of anti-entropy partners. Knowing every vnode is
// cheap (the routing map); talking to every host each round is what costs N².
//
// Members are grouped into Kademlia buckets by the length of their common
// prefix with self. The round contacts one member per non-empty bucket and
// rotates within it, so every member is reached within |bucket| rounds. One
// former host (still forwarding for stale peers) is added per round, rotating.
//
// GOS-1: in every round, for every target t, the contacted member of t's
// bucket shares a strictly longer prefix with t. A fact therefore crosses the
// whole network in at most depth(vnode trie) rounds of successful exchanges,
// whichever member each bucket picks. See docs/protocol/gossip.md.
func GossipPeers(self tree.ID, selfHost string, members []GossipMember, former []string, round uint64) []string {
	var buckets [tree.Size*8 + 1][]GossipMember
	for _, m := range members {
		if m.ID == self || m.Host == "" {
			continue
		}
		cpl := tree.CommonPrefixLen(self, m.ID)
		buckets[cpl] = append(buckets[cpl], m)
	}
	// Decorrelate nodes so a bucket's members are not all picked in lockstep.
	salt := binary.BigEndian.Uint64(self[:8])
	seen := map[string]bool{selfHost: true}
	var out []string
	add := func(host string) {
		if !seen[host] {
			seen[host] = true
			out = append(out, host)
		}
	}
	for i, bucket := range buckets {
		if len(bucket) == 0 {
			continue
		}
		sort.Slice(bucket, func(a, b int) bool { return bytes.Compare(bucket[a].ID[:], bucket[b].ID[:]) < 0 })
		add(bucket[(round+salt+uint64(i))%uint64(len(bucket))].Host)
	}
	var rest []string
	for _, host := range former {
		if !seen[host] {
			rest = append(rest, host)
		}
	}
	if len(rest) > 0 {
		sort.Strings(rest)
		add(rest[(round+salt)%uint64(len(rest))])
	}
	return out
}

// GossipTargets returns this round's partners from the durable authority:
// current holders by bucket, plus one former holder (genesis or a certificate
// donor) that may still be the only contact a stale peer has.
func (s *Service) GossipTargets(round uint64) ([]string, error) {
	state, err := s.Store.CausalState()
	if err != nil {
		return nil, err
	}
	authority, err := state.Authority()
	if err != nil {
		return nil, err
	}
	snapshot, err := s.Store.CausalRouting()
	if err != nil {
		return nil, err
	}
	view := snapshot.Current()
	tokens, err := authority.Leaves(causal.Region{})
	if err != nil {
		return nil, err
	}
	current := map[string]bool{}
	var members []GossipMember
	var former []string
	for _, token := range tokens {
		grant, err := authority.Grant(token)
		if err != nil {
			return nil, err
		}
		id, ok := view.IDOf(grant.Holder.VNode)
		if current[grant.Holder.Host] {
			continue
		}
		if !ok {
			// Holds a token but is not active in this view yet: rotate it with
			// the former holders rather than dropping it.
			former = append(former, grant.Holder.Host)
			continue
		}
		current[grant.Holder.Host] = true
		members = append(members, GossipMember{ID: id, Host: grant.Holder.Host})
	}
	// A vnode activated via a per-zone proof (ACT-1) owns live zones and
	// appears in Knowledge before its region certificate is emitted. Include it
	// as a gossip member immediately so peers sync with it and KnownVNodes
	// stays consistent with KnowledgeBytes.
	for _, a := range state.Delta.Activations {
		if a.Holder.Host == "" || current[a.Holder.Host] {
			continue
		}
		if id, ok := view.IDOf(a.VNode.Name); ok {
			current[a.Holder.Host] = true
			members = append(members, GossipMember{ID: id, Host: a.Holder.Host})
		}
	}
	for _, host := range append([]string{state.Genesis.Holder.Host}, certificateDonors(state.Delta.Certificates)...) {
		if !current[host] {
			former = append(former, host)
		}
	}
	metrics.Gossip.KnownVNodes.Store(int64(len(members)))
	return GossipPeers(s.VNode.ID, s.Self.Host, members, former, round), nil
}

func certificateDonors(certificates []causal.Certificate) []string {
	hosts := make([]string, 0, len(certificates))
	for _, c := range certificates {
		hosts = append(hosts, c.From.Host)
	}
	return hosts
}
