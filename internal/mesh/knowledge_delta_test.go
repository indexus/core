package mesh

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/tree"
)

func deltaJoinFixture(t *testing.T) (*knowledgeJSONTransport, *Service, *Service, causal.Digest) {
	t.Helper()
	wire, sender, receiver := knowledgeWireFixture(t)
	if _, err := sender.call(context.Background(), receiver.Self.Host, Request{Kind: "exchange"}); err != nil {
		t.Fatal(err)
	}
	head, _ := sender.knowledge.peers.deltaHead(receiver.Self.Host)
	if err := sender.Join(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Reuse the pre-Join receipt deliberately: its coverage is known at both ends.
	sender.knowledge.acknowledge(receiver.Self.Host, causal.Digest{})
	sender.knowledge.peers.deltaAck(receiver.Self.Host, head, true)
	receiver.knowledge.mu.Lock()
	receiver.knowledge.verified = map[causal.Digest]struct{}{head: {}}
	receiver.knowledge.receipts = []causal.Digest{head}
	receiver.knowledge.mu.Unlock()
	wire.requests, wire.responses = nil, nil
	return wire, sender, receiver, head
}
func TestKnowledgeDeltaJoinSendsOnlyMissingFacts(t *testing.T) {
	wire, sender, receiver, head := deltaJoinFixture(t)
	for range 2 {
		if _, err := sender.call(context.Background(), receiver.Self.Host, Request{Kind: "exchange"}); err != nil {
			t.Fatal(err)
		}
	}
	first := wire.requests[0]
	if first.Knowledge == nil || first.KnowledgeBase != head || first.KnowledgeVersion != knowledgeDeltaVersion(head, *first.Knowledge) {
		t.Fatal("no base-bound delta after Join")
	}
	if len(wire.requests) != 2 || wire.requests[1].Knowledge != nil {
		t.Fatal("did not resume references")
	}
	a, _ := sender.Store.CausalRouting()
	b, _ := receiver.Store.CausalRouting()
	if a.FactsDigest() != b.FactsDigest() {
		t.Fatal("different validated facts")
	}
	knowledgeAssertRows(t, receiver, 0)
}
func TestKnowledgeDeltaEvictedBaseRetriesFullBeforeDispatch(t *testing.T) {
	wire, sender, receiver, _ := deltaJoinFixture(t)
	receiver.knowledge.deltas = knowledgeDeltaCache{}
	if _, err := sender.call(context.Background(), receiver.Self.Host, Request{Kind: "exchange"}); err != nil {
		t.Fatal(err)
	}
	if len(wire.requests) != 2 || wire.requests[0].KnowledgeBase == (causal.Digest{}) || !wire.responses[0].NeedKnowledge || wire.requests[1].KnowledgeBase != (causal.Digest{}) || wire.requests[1].Knowledge == nil {
		t.Fatal("base miss did not fall back to full")
	}
	knowledgeAssertRows(t, receiver, 0)
}
func TestKnowledgeDeltaBadBaseAndHashCannotDispatchWrite(t *testing.T) {
	_, sender, receiver, head := deltaJoinFixture(t)
	frame, err := sender.knowledgeFrame(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	packet := sender.knowledge.packet(frame, head)
	if packet.body == nil || packet.base == (causal.Digest{}) {
		t.Fatal("fixture did not produce delta")
	}
	request := knowledgeWrite("forbidden")
	request.KnowledgeDeltas, request.Knowledge, request.KnowledgeVersion, request.KnowledgeBase = true, packet.body, packet.version, packet.base
	wrong := request
	wrong.KnowledgeBase = causal.Hash("absent-base")
	out, err := receiver.Handle(context.Background(), wrong)
	if !errors.Is(err, causal.ErrDependency) || !out.NeedKnowledge || out.Applied {
		t.Fatal("unknown base dispatched write")
	}
	raw, _ := json.Marshal(request)
	var corrupt Request
	if err := json.Unmarshal(raw, &corrupt); err != nil {
		t.Fatal(err)
	}
	corrupt.Knowledge.Delta.Certificates[0].Operation += "-corrupt"
	if out, err := receiver.Handle(context.Background(), corrupt); !errors.Is(err, causal.ErrConflict) || out.Applied {
		t.Fatalf("corrupt delta accepted: %v", err)
	}
	knowledgeAssertRows(t, receiver, 0)
}
func TestKnowledgeDeltaLegacyPeerNeverReceivesDelta(t *testing.T) {
	net, nodes := meshFixture(t, 2)
	sender, receiver := nodes[1], nodes[0]
	var bodies, refs int
	sender.Peers = transportFunc(func(ctx context.Context, host string, r Request) (Response, error) {
		if r.KnowledgeBase != (causal.Digest{}) {
			t.Error("delta sent without negotiated support")
		}
		if r.Knowledge != nil {
			bodies++
		} else {
			refs++
		}
		r.KnowledgeDeltas = false
		out, err := net.Exchange(ctx, host, r)
		out.KnowledgeDeltas = false
		return out, err
	})
	for range 3 {
		if _, err := sender.call(context.Background(), receiver.Self.Host, Request{Kind: "exchange"}); err != nil {
			t.Fatal(err)
		}
	}
	if bodies != 1 || refs != 2 {
		t.Fatalf("legacy full/reference regression: bodies=%d refs=%d", bodies, refs)
	}
}
func TestKnowledgeDeltaConcurrentExchanges(t *testing.T) {
	_, sender, receiver, _ := deltaJoinFixture(t)
	var wait sync.WaitGroup
	for range 16 {
		wait.Go(func() {
			if _, err := sender.call(context.Background(), receiver.Self.Host, Request{Kind: "exchange"}); err != nil {
				t.Error(err)
			}
		})
	}
	wait.Wait()
	knowledgeAssertRows(t, receiver, 0)
}
func TestKnowledgeDeltaCoverageBudgets(t *testing.T) {
	var cache knowledgeDeltaCache
	for i := 0; i < knowledgeCoverageLimit+1; i++ {
		cache.put(causal.Hash(i), &knowledgeCoverage{facts: map[knowledgeFact]struct{}{{digest: causal.Hash(i)}: {}}})
	}
	if cache.get(causal.Hash(0)) != nil || len(cache.entries) != knowledgeCoverageLimit || cache.facts != knowledgeCoverageLimit {
		t.Fatal("receipt budget not enforced")
	}
	oversized := &knowledgeCoverage{facts: make(map[knowledgeFact]struct{})}
	for i := 0; i < knowledgeCoverageFacts+1; i++ {
		oversized.facts[knowledgeFact{digest: causal.Hash(i)}] = struct{}{}
	}
	cache.put(causal.Hash("too-large"), oversized)
	if cache.get(causal.Hash("too-large")) != nil {
		t.Fatal("oversized coverage retained")
	}
}

func TestKnowledgeDeltaMissingAncestorDoesNotAcknowledgeOrWrite(t *testing.T) {
	_, sender, receiver, head := deltaJoinFixture(t)
	frame, err := sender.knowledgeFrame(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	packet := sender.knowledge.packet(frame, head)
	k := *packet.body
	k.Delta = k.Delta.Clone()
	k.Delta.Certificates[0].Previous.Certificate = causal.Hash("missing-ancestor")
	k.Delta.Certificates[0].Op.Sequence += 1000 // a new operation, not a replay already represented by a checkpoint
	version := knowledgeDeltaVersion(head, k)
	request := knowledgeWrite("missing-parent")
	request.KnowledgeDeltas, request.Knowledge, request.KnowledgeVersion, request.KnowledgeBase = true, &k, version, head
	out, err := receiver.Handle(context.Background(), request)
	if !errors.Is(err, causal.ErrDependency) || out.Applied || receiver.knowledge.has(version) || receiver.knowledge.deltas.get(version) != nil {
		t.Fatalf("incomplete packet acknowledged: %v", err)
	}
	knowledgeAssertRows(t, receiver, 0)
}

func TestKnowledgeDeltaBidirectionalOnlyNewFacts(t *testing.T) {
	wire, sender, receiver := knowledgeWireFixture(t)
	add := func(s *Service, begin, end int) {
		t.Helper()
		state, err := s.Store.CausalRouting()
		if err != nil {
			t.Fatal(err)
		}
		var intents []causal.JoinIntent
		for i := begin; i < end; i++ {
			intents = append(intents, causal.JoinIntent{Author: s.Self, Dependencies: causal.Frontier{}, Plan: protocol.TopologyPlan{BaseDigest: state.Current().Digest, Reason: protocol.ReasonRegionalAdd, Add: []tree.VNodeDescriptor{{Name: fmt.Sprintf("future-%d", i), ID: tree.ID{byte(i + 2), 3}}}}})
		}
		if err := s.Store.MergeCausal(causal.TopologyDelta{Intents: intents}); err != nil {
			t.Fatal(err)
		}
	}
	add(sender, 0, 50)
	add(receiver, 50, 100)
	if _, err := sender.call(context.Background(), receiver.Self.Host, Request{Kind: "exchange"}); err != nil {
		t.Fatal(err)
	}
	add(sender, 100, 101)
	add(receiver, 101, 102)
	wire.requests, wire.responses = nil, nil
	if _, err := sender.call(context.Background(), receiver.Self.Host, Request{Kind: "exchange"}); err != nil {
		t.Fatal(err)
	}
	r, out := wire.requests[0], wire.responses[0]
	if r.KnowledgeBase == (causal.Digest{}) || out.KnowledgeBase == (causal.Digest{}) || r.Knowledge == nil || len(r.Knowledge.Delta.Intents) != 1 || len(out.Knowledge.Delta.Intents) != 1 {
		t.Fatal("repeated old facts instead of one new intent each way")
	}
	a, _ := sender.Store.CausalRouting()
	b, _ := receiver.Store.CausalRouting()
	if a.FactsDigest() != b.FactsDigest() {
		t.Fatal("did not converge")
	}
	complete, err := sender.Knowledge(nil)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(complete)
	delta, _ := json.Marshal(r.Knowledge)
	if len(delta)*10 >= len(raw) {
		t.Fatalf("delta not small: delta=%d full=%d", len(delta), len(raw))
	}
	t.Logf("validated intent delta=%d complete=%d bytes", len(delta), len(raw))
}

func TestKnowledgeDeltaConservativeCoverageCannotInventFacts(t *testing.T) {
	var cache knowledgeDeltaCache
	one, two, three := knowledgeFact{digest: causal.Hash(1)}, knowledgeFact{digest: causal.Hash(2)}, knowledgeFact{digest: causal.Hash(3)}
	v := causal.Hash("receipt")
	cache.put(v, &knowledgeCoverage{facts: map[knowledgeFact]struct{}{one: {}, two: {}}})
	// Current local state has a new fact the receipt never represented. It must
	// not become known at the peer simply because it is in our current snapshot.
	cache.restrict(v, &knowledgeCoverage{facts: map[knowledgeFact]struct{}{two: {}, three: {}}})
	got := cache.get(v)
	if len(got.facts) != 1 || cache.facts != 1 {
		t.Fatal("obsolete coverage retained")
	}
	if _, ok := got.facts[two]; !ok {
		t.Fatal("intersection lost known fact")
	}
	if _, ok := got.facts[three]; ok {
		t.Fatal("invented peer knowledge")
	}
}

func TestKnowledgeReferenceReusesReceiptLearnedFromAnotherPeer(t *testing.T) {
	net, nodes := meshFixture(t, 3)
	wire := &knowledgeJSONTransport{net: net}
	for _, s := range nodes {
		s.Peers = wire
	}
	ctx := context.Background()
	// A and B share a receipt; B teaches it to C independently of A.
	a, b, c := nodes[1], nodes[0], nodes[2]
	if _, err := a.call(ctx, b.Self.Host, Request{Kind: "exchange"}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.call(ctx, c.Self.Host, Request{Kind: "exchange"}); err != nil {
		t.Fatal(err)
	}
	if a.knowledge.peers.get(c.Self.Host) != (causal.Digest{}) {
		t.Fatal("fixture already contacted C")
	}
	wire.requests, wire.responses = nil, nil
	if _, err := a.call(ctx, c.Self.Host, Request{Kind: "exchange"}); err != nil {
		t.Fatal(err)
	}
	if len(wire.requests) != 1 || wire.requests[0].Knowledge != nil || wire.responses[0].NeedKnowledge {
		t.Fatal("first contact repeated a bundle C already learned from B")
	}
}

func TestKnowledgeConservativeReceiptCannotSendDeltaToLegacyPeer(t *testing.T) {
	net, nodes := meshFixture(t, 2)
	sender, receiver := nodes[1], nodes[0]
	if err := sender.Join(context.Background()); err != nil {
		t.Fatal(err)
	}
	frame, err := sender.knowledgeFrame(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	sender.knowledge.deltas.put(frame.version, frame.coverage())
	sender.knowledge.deltas.restrict(frame.version, &knowledgeCoverage{identity: frame.coverage().identity, facts: map[knowledgeFact]struct{}{}})
	sender.knowledge.acknowledge(receiver.Self.Host, causal.Digest{})
	sender.knowledge.peers.deltaAck(receiver.Self.Host, causal.Digest{}, false)
	sender.Peers = transportFunc(func(ctx context.Context, host string, r Request) (Response, error) {
		if r.KnowledgeBase != (causal.Digest{}) {
			t.Error("unnegotiated delta from a narrowed receipt")
		}
		r.KnowledgeDeltas = false
		out, err := net.Exchange(ctx, host, r)
		out.KnowledgeDeltas = false
		return out, err
	})
	if _, err := sender.call(context.Background(), receiver.Self.Host, Request{Kind: "exchange"}); err != nil {
		t.Fatal(err)
	}
}
