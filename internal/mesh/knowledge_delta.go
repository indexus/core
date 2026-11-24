package mesh

import (
	"context"
	"sync"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/metrics"
)

// Receipts are transport acknowledgements, never installed authority. Evicting
// a coverage merely forces a complete packet. Both budgets bound retained keys.
const knowledgeCoverageLimit = 128
const knowledgeCoverageFacts = 65536

type knowledgeFact struct {
	kind   byte
	digest causal.Digest
}
type knowledgeCoverage struct {
	identity causal.Digest
	facts    map[knowledgeFact]struct{}
}
type knowledgePacket struct {
	body          *Knowledge
	version, base causal.Digest
}
type knowledgeDeltaCache struct {
	mu      sync.Mutex
	entries map[causal.Digest]*knowledgeCoverage
	order   []causal.Digest
	facts   int
}

func (c *knowledgeDeltaCache) get(v causal.Digest) *knowledgeCoverage {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.entries[v] // immutable after publication
}
func (c *knowledgeDeltaCache) put(v causal.Digest, coverage *knowledgeCoverage) {
	if coverage == nil || len(coverage.facts) > knowledgeCoverageFacts {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[causal.Digest]*knowledgeCoverage)
	}
	if _, ok := c.entries[v]; ok {
		return
	}
	for len(c.order) > 0 && (len(c.order) >= knowledgeCoverageLimit || c.facts+len(coverage.facts) > knowledgeCoverageFacts) {
		old := c.order[0]
		c.order = c.order[1:]
		c.facts -= len(c.entries[old].facts)
		delete(c.entries, old)
		metrics.Gossip.CoverageEvictions.Add(1)
	}
	c.entries[v] = coverage
	c.order = append(c.order, v)
	c.facts += len(coverage.facts)
}

// restrict keeps a conservative receipt coverage: forgetting an old fact may
// resend it, but cannot claim the peer received something it did not. It also
// prevents superseded point proofs from accumulating through receipt chains.
func (c *knowledgeDeltaCache) restrict(v causal.Digest, current *knowledgeCoverage) {
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.entries[v]
	if old == nil || old.identity != current.identity {
		return
	}
	if len(old.facts) <= len(current.facts) && coverageContains(current, old) {
		return
	}
	keep := &knowledgeCoverage{identity: old.identity, facts: make(map[knowledgeFact]struct{})}
	for fact := range current.facts {
		if _, ok := old.facts[fact]; ok {
			keep.facts[fact] = struct{}{}
		}
	}
	c.facts += len(keep.facts) - len(old.facts)
	c.entries[v] = keep
}
func knowledgeIdentity(k Knowledge) causal.Digest {
	return causal.Hash(struct {
		Root    any
		Genesis causal.Genesis
	}{k.Root, k.Genesis})
}
func filterKnowledgeFacts[T any](values []T, kind byte, base *knowledgeCoverage, into map[knowledgeFact]struct{}) []T {
	var out []T
	for _, value := range values {
		key := knowledgeFact{kind, causal.Hash(value)}
		if into != nil {
			into[key] = struct{}{}
		}
		if base == nil {
			out = append(out, value)
			continue
		}
		if _, ok := base.facts[key]; !ok {
			out = append(out, value)
		}
	}
	return out
}
func knowledgeDifference(k Knowledge, base *knowledgeCoverage) (Knowledge, *knowledgeCoverage) {
	coverage := &knowledgeCoverage{identity: knowledgeIdentity(k), facts: make(map[knowledgeFact]struct{})}
	if base != nil {
		for fact := range base.facts {
			coverage.facts[fact] = struct{}{}
		}
	}
	d := k.Delta
	if d.Checkpoint != nil {
		key := knowledgeFact{6, causal.Hash(d.Checkpoint)}
		coverage.facts[key] = struct{}{}
		if base != nil {
			if _, known := base.facts[key]; known {
				d.Checkpoint = nil
			}
		}
	}
	d.Skipped = filterKnowledgeFacts(d.Skipped, 7, base, coverage.facts)

	d.Intents = filterKnowledgeFacts(d.Intents, 0, base, coverage.facts)
	d.Placements = filterKnowledgeFacts(d.Placements, 1, base, coverage.facts)
	d.Activations = filterKnowledgeFacts(d.Activations, 2, base, coverage.facts)
	d.Certificates = filterKnowledgeFacts(d.Certificates, 3, base, coverage.facts)
	d.ZoneTransfers = filterKnowledgeFacts(d.ZoneTransfers, 4, base, coverage.facts)
	d.Retirements = filterKnowledgeFacts(d.Retirements, 5, base, coverage.facts)
	k.Delta = d
	return k, coverage
}
func knowledgeDeltaVersion(base causal.Digest, k Knowledge) causal.Digest {
	return causal.Hash(struct {
		Domain    string
		Base      causal.Digest
		Knowledge Knowledge
	}{"indexus-knowledge-delta-v1", base, k})
}
func (f *knowledgeFrame) coverage() *knowledgeCoverage {
	f.indexOnce.Do(func() { _, f.index = knowledgeDifference(f.knowledge, nil) })
	return f.index
}
func coverageContains(have, want *knowledgeCoverage) bool {
	if have == nil || want == nil || have.identity != want.identity {
		return false
	}
	for fact := range want.facts {
		if _, ok := have.facts[fact]; !ok {
			return false
		}
	}
	return true
}
func (w *knowledgeWire) packet(f *knowledgeFrame, head causal.Digest) knowledgePacket {
	base := w.deltas.get(head)
	if base != nil && base.identity == knowledgeIdentity(f.knowledge) {
		if coverageContains(base, f.coverage()) {
			w.deltas.restrict(head, f.coverage())
			metrics.Gossip.ReferencePackets.Add(1)
			return knowledgePacket{version: head}
		}
		delta, _ := knowledgeDifference(f.knowledge, base)
		// Same clone discipline as complete packets: callers cannot mutate the cache.
		delta.Delta = delta.Delta.Clone()
		v := knowledgeDeltaVersion(head, delta)
		// Every current fact is either in the base or in this delta. Retaining
		// only this proven subset avoids keeping superseded historical keys.
		w.deltas.put(v, f.coverage())
		metrics.Gossip.DeltaPackets.Add(1)
		w.remember(v)
		return knowledgePacket{body: &delta, version: v, base: head}
	}
	metrics.Gossip.FullPackets.Add(1)
	k, _ := f.copy()
	w.deltas.put(f.version, f.coverage())
	w.remember(f.version)
	return knowledgePacket{body: &k, version: f.version}
}
func (s *Service) respondKnowledgePacket(ctx context.Context, known causal.Digest, incremental bool) (knowledgePacket, error) {
	if !incremental {
		k, v, err := s.respondKnowledge(ctx, known)
		p := knowledgePacket{version: v}
		if k.Genesis.Cluster != "" {
			p.body = &k
		}
		return p, err
	}
	f, err := s.knowledgeFrame(ctx)
	if err != nil {
		return knowledgePacket{}, err
	}
	return s.knowledge.packet(f, known), nil
}
