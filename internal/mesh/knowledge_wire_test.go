package mesh

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// Every request and response crosses an actual JSON boundary. The transport
// deliberately keeps no shared Knowledge pointers with either Service.
type knowledgeJSONTransport struct {
	net         *network
	mu          sync.Mutex
	requests    []Request
	responses   []Response
	corruptNext bool
	loseNext    bool
	after       func(Request, Response)
}

func (w *knowledgeJSONTransport) Exchange(ctx context.Context, host string, in Request) (Response, error) {
	raw, err := json.Marshal(in)
	if err != nil {
		return Response{}, err
	}
	var request Request
	if err = json.Unmarshal(raw, &request); err != nil {
		return Response{}, err
	}
	w.mu.Lock()
	w.requests = append(w.requests, request)
	if w.corruptNext && request.Knowledge != nil {
		w.corruptNext = false
		request.Knowledge.Root.Name = "transport-corruption"
	}
	w.mu.Unlock()
	out, callErr := w.net.Exchange(ctx, host, request)
	raw, err = json.Marshal(out)
	if err != nil {
		return Response{}, err
	}
	var response Response
	if err = json.Unmarshal(raw, &response); err != nil {
		return Response{}, err
	}
	w.mu.Lock()
	w.responses = append(w.responses, response)
	after := w.after
	lose := w.loseNext
	if lose {
		w.loseNext = false
	}
	w.mu.Unlock()
	if after != nil {
		after(request, response)
	}
	if lose {
		return Response{}, errors.New("ACK lost after commit")
	}
	return response, callErr
}
func knowledgeWireFixture(t *testing.T) (*knowledgeJSONTransport, *Service, *Service) {
	net, nodes := meshFixture(t, 2)
	wire := &knowledgeJSONTransport{net: net}
	for _, node := range nodes {
		node.Peers = wire
	}
	return wire, nodes[1], nodes[0]
}
func knowledgeWrite(id string) Request {
	return Request{Kind: "write", RequestID: "request-" + id, Record: &storage.Record{Collection: "Collection000000", Location: "aa", ID: id, Metrics: []float64{1}}}
}
func knowledgeAssertRows(t *testing.T, s *Service, want int) {
	t.Helper()
	inventory, err := s.Store.Inventory(true)
	if err != nil {
		t.Fatal(err)
	}
	rows := 0
	for _, snapshot := range inventory {
		rows += len(snapshot.Records)
	}
	if rows != want {
		t.Fatalf("durable rows=%d want %d", rows, want)
	}
}

func TestKnowledgeWireFullThenReferencesAndReceiverRestart(t *testing.T) {
	t.Parallel()
	wire, sender, receiver := knowledgeWireFixture(t)
	ctx := context.Background()
	for range 2 {
		if _, err := sender.call(ctx, receiver.Self.Host, Request{Kind: "exchange"}); err != nil {
			t.Fatal(err)
		}
	}
	if len(wire.requests) != 2 || wire.requests[0].Knowledge == nil || wire.requests[1].Knowledge != nil {
		t.Fatal("expected full bundle followed by reference")
	}
	if wire.responses[0].Knowledge.Genesis.Cluster != "" || wire.responses[1].Knowledge.Genesis.Cluster != "" {
		t.Fatal("known response unnecessarily repeated facts")
	}
	// Same durable store, fresh process cache. A reference on a control RPC
	// must trigger NeedKnowledge; exchangeKnowledge then retries with the full
	// bundle. An explicit reference miss on a write still fails before dispatch.
	fresh := &Service{Store: receiver.Store, Self: receiver.Self, VNode: receiver.VNode, Peers: wire}
	t.Cleanup(fresh.Close)
	wire.net.nodes[receiver.Self.Host] = fresh
	missWrite, err := fresh.Handle(ctx, Request{Kind: "write", KnowledgeVersion: wire.requests[0].KnowledgeVersion, RequestID: "before-sync", Record: knowledgeWrite("before-sync").Record})
	if !errors.Is(err, causal.ErrDependency) || !missWrite.NeedKnowledge || missWrite.Applied || missWrite.Mutation.Seq != 0 {
		t.Fatalf("reference miss dispatched write: out=%+v err=%v", missWrite, err)
	}
	knowledgeAssertRows(t, fresh, 0)
	if _, err := sender.call(ctx, fresh.Self.Host, Request{Kind: "exchange"}); err != nil {
		t.Fatal(err)
	}
	if len(wire.requests) != 4 || wire.requests[2].Knowledge != nil || wire.requests[3].Knowledge == nil {
		t.Fatal("restart did not trigger reference miss/full retransmission")
	}
	miss := wire.responses[2]
	if !miss.NeedKnowledge || miss.AcceptedKnowledge != (causal.Digest{}) {
		t.Fatalf("reference miss did not reject before accept: %+v", miss)
	}
	if _, err := sender.call(ctx, fresh.Self.Host, knowledgeWrite("after-restart")); err != nil {
		t.Fatal(err)
	}
	knowledgeAssertRows(t, fresh, 1)
}

func TestKnowledgeWireLostACKRetriesIdempotently(t *testing.T) {
	t.Parallel()
	wire, sender, receiver := knowledgeWireFixture(t)
	ctx := context.Background()
	// A lost ACK never caches peer acknowledgement. The retry can probe a
	// locally retained receipt; an unknown reference would fall back to full.
	wire.loseNext = true
	if _, err := sender.call(ctx, receiver.Self.Host, Request{Kind: "exchange"}); err == nil {
		t.Fatal("lost exchange ACK unexpectedly succeeded")
	}
	if sender.knowledge.peers.get(receiver.Self.Host) != (causal.Digest{}) {
		t.Fatal("lost ACK was treated as confirmation")
	}
	if _, err := sender.call(ctx, receiver.Self.Host, Request{Kind: "exchange"}); err != nil {
		t.Fatal(err)
	}
	if len(wire.requests) != 2 || wire.requests[0].Knowledge == nil || wire.requests[1].Knowledge != nil {
		t.Fatal("lost-ACK retry did not safely probe the previously delivered receipt")
	}
	// Write with lost ACK retries idempotently without carrying Knowledge.
	wire.loseNext = true
	request := knowledgeWrite("once")
	if _, err := sender.call(ctx, receiver.Self.Host, request); err == nil {
		t.Fatal("lost write ACK unexpectedly succeeded")
	}
	knowledgeAssertRows(t, receiver, 1)
	replay, err := sender.call(ctx, receiver.Self.Host, request)
	if err != nil {
		t.Fatal(err)
	}
	if !wire.responses[2].Applied || replay.Applied || replay.Mutation.Seq != wire.responses[2].Mutation.Seq {
		t.Fatal("retry repeated the write or changed its result")
	}
	knowledgeAssertRows(t, receiver, 1)
}

func TestKnowledgeWireCorruptFullHashRejectedBeforeWriteAndCopyIsolated(t *testing.T) {
	t.Parallel()
	wire, sender, receiver := knowledgeWireFixture(t)
	before, err := sender.KnowledgeVersion()
	if err != nil {
		t.Fatal(err)
	}
	// Corrupt knowledge on a control RPC is rejected and never pollutes the cached frame.
	wire.corruptNext = true
	if _, err = sender.call(context.Background(), receiver.Self.Host, Request{Kind: "exchange"}); !errors.Is(err, causal.ErrConflict) {
		t.Fatalf("corrupt full hash on exchange: %v", err)
	}
	after, err := sender.KnowledgeVersion()
	if err != nil {
		t.Fatal(err)
	}
	if before != after {
		t.Fatal("transport mutated the cached frame")
	}
	// Corrupt knowledge explicitly attached to a write is still rejected before applying any row.
	corruptKnowledge, err := sender.Knowledge(nil)
	if err != nil {
		t.Fatal(err)
	}
	corruptKnowledge.Root.Name = "transport-corruption"
	corruptWrite := knowledgeWrite("safe")
	corruptWrite.Knowledge = &corruptKnowledge
	corruptWrite.KnowledgeVersion = before
	if _, err = receiver.Handle(context.Background(), corruptWrite); !errors.Is(err, causal.ErrConflict) {
		t.Fatalf("corrupt full hash on write: %v", err)
	}
	knowledgeAssertRows(t, receiver, 0)
	if _, err = sender.call(context.Background(), receiver.Self.Host, Request{Kind: "exchange"}); err != nil {
		t.Fatalf("cached frame poisoned by transport copy: %v", err)
	}
	if _, err = sender.call(context.Background(), receiver.Self.Host, knowledgeWrite("safe")); err != nil {
		t.Fatal(err)
	}
	knowledgeAssertRows(t, receiver, 1)
	// Response copies are isolated from the receiver's reusable frame as well.
	response, version, err := receiver.respondKnowledge(context.Background(), causal.Digest{})
	if err != nil {
		t.Fatal(err)
	}
	response.Root.Name = "caller-mutation"
	response2, version2, err := receiver.respondKnowledge(context.Background(), causal.Digest{})
	if err != nil {
		t.Fatal(err)
	}
	if version != version2 || response2.Root.Name == response.Root.Name {
		t.Fatal("response mutation polluted cached facts")
	}
}

func TestKnowledgeWireReferenceStillChecksDurableFreeze(t *testing.T) {
	t.Parallel()
	wire, sender, receiver := knowledgeWireFixture(t)
	ctx := context.Background()
	if _, err := sender.call(ctx, receiver.Self.Host, knowledgeWrite("seed")); err != nil {
		t.Fatal(err)
	}
	before, err := receiver.Store.CausalRouting()
	if err != nil {
		t.Fatal(err)
	}
	state, err := receiver.Store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	zone, err := tree.NewZoneKey("Collection000000", "aa")
	if err != nil {
		t.Fatal(err)
	}
	var mask tree.ID
	for i := range mask {
		mask[i] = 0xff
	}
	offer, err := receiver.Store.PrepareCausal("metadata-cache-freeze", state.Installed[0], sender.Self, tree.Region{Mask: mask, Value: zone.ID})
	if err != nil || !offer.Frozen {
		t.Fatalf("prepare freeze: %v/%v", offer.Frozen, err)
	}
	after, err := receiver.Store.CausalRouting()
	if err != nil {
		t.Fatal(err)
	}
	if before.FactsDigest() != after.FactsDigest() {
		t.Fatal("test requires local freeze without facts change")
	}
	out, err := sender.call(ctx, receiver.Self.Host, knowledgeWrite("frozen"))
	if !errors.Is(err, storage.ErrFrozen) || out.Applied {
		t.Fatalf("cached metadata bypassed freeze: applied=%v err=%v", out.Applied, err)
	}
	sender.knowledge.waitSync()
	wire.mu.Lock()
	var writeReq *Request
	for i := len(wire.requests) - 1; i >= 0; i-- {
		if wire.requests[i].Kind == "write" {
			r := wire.requests[i]
			writeReq = &r
			break
		}
	}
	wire.mu.Unlock()
	if writeReq == nil || writeReq.Knowledge != nil {
		t.Fatal("freeze test write unexpectedly carried knowledge")
	}
	snapshot, err := receiver.Store.Snapshot(zone)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Records) != 1 || snapshot.Records[0].ID != "seed" {
		t.Fatal("frozen write changed durable records")
	}
}

func TestKnowledgeWireCachesAreBoundedAndEvictionForcesMiss(t *testing.T) {
	t.Parallel()
	var wire knowledgeWire
	for i := 0; i <= knowledgeReceiptLimit; i++ {
		var digest causal.Digest
		digest[0] = byte(i)
		digest[1] = byte(i >> 8)
		wire.remember(digest)
	}
	if len(wire.receipts) != knowledgeReceiptLimit || len(wire.verified) != knowledgeReceiptLimit || wire.has(causal.Digest{}) {
		t.Fatal("receipt cache failed to evict oldest bundle")
	}
	for i := 0; i <= knowledgePeerLimit; i++ {
		wire.acknowledge(fmt.Sprint(i), causal.Digest{1})
	}
	if len(wire.peers.versions) != knowledgePeerLimit || wire.peerHas("0", causal.Digest{1}) {
		t.Fatal("peer cache failed to evict oldest cursor")
	}
}

func TestKnowledgeWireRejectsServiceReboundToAnotherStore(t *testing.T) {
	t.Parallel()
	wire, sender, receiver := knowledgeWireFixture(t)
	if _, err := sender.call(context.Background(), receiver.Self.Host, Request{Kind: "exchange"}); err != nil {
		t.Fatal(err)
	}
	if _, err := sender.call(context.Background(), receiver.Self.Host, knowledgeWrite("seed")); err != nil {
		t.Fatal(err)
	}
	sender.knowledge.waitSync()
	_, otherNodes := meshFixture(t, 1)
	receiver.Store = otherNodes[0].Store
	wire.mu.Lock()
	version := wire.requests[0].KnowledgeVersion
	wire.mu.Unlock()
	out, err := receiver.Handle(context.Background(), Request{Kind: "write", KnowledgeVersion: version, Record: knowledgeWrite("forbidden").Record, RequestID: "rebound"})
	if !errors.Is(err, causal.ErrConflict) || out.Applied {
		t.Fatalf("rebound Service reused receipts: applied=%v err=%v", out.Applied, err)
	}
	knowledgeAssertRows(t, receiver, 0)
}

func TestKnowledgeWireJoinInvalidatesFrameThenResumesReferences(t *testing.T) {
	t.Parallel()
	wire, sender, receiver := knowledgeWireFixture(t)
	ctx := context.Background()
	if _, err := sender.call(ctx, receiver.Self.Host, Request{Kind: "exchange"}); err != nil {
		t.Fatal(err)
	}
	before, err := sender.KnowledgeVersion()
	if err != nil {
		t.Fatal(err)
	}
	if err = sender.Join(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := sender.KnowledgeVersion()
	if err != nil {
		t.Fatal(err)
	}
	if before == after {
		t.Fatal("Join facts reused the previous frame")
	}
	// A previous peer acknowledgement of genesis cannot authorize a reference
	// to a newly certified activation bundle. Make that stale cursor explicit.
	sender.knowledge.acknowledge(receiver.Self.Host, before)
	// Exercise the full legacy restart path with no retained local coverage;
	// delta and cross-peer reference behavior have separate tests.
	sender.knowledge.deltas = knowledgeDeltaCache{}
	sender.knowledge.peers.deltaAck(receiver.Self.Host, before, false)
	wire.requests = nil
	wire.responses = nil
	for range 2 {
		if _, err = sender.call(ctx, receiver.Self.Host, Request{Kind: "exchange"}); err != nil {
			t.Fatal(err)
		}
	}
	if len(wire.requests) != 2 || wire.requests[0].Knowledge == nil || wire.requests[1].Knowledge != nil || wire.requests[0].KnowledgeVersion != after {
		t.Fatal("changed facts were not sent full before references resumed")
	}
	full, err := json.Marshal(wire.requests[0])
	if err != nil {
		t.Fatal(err)
	}
	ref, err := json.Marshal(wire.requests[1])
	if err != nil {
		t.Fatal(err)
	}
	fullResponse, _, err := receiver.respondKnowledge(context.Background(), causal.Digest{})
	if err != nil {
		t.Fatal(err)
	}
	reply, err := json.Marshal(Response{Knowledge: fullResponse, KnowledgeVersion: after, AcceptedKnowledge: after})
	if err != nil {
		t.Fatal(err)
	}
	knownReply, err := json.Marshal(wire.responses[1])
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("stable post-Join JSON bytes: Request full=%d reference=%d; Response full=%d reference=%d", len(full), len(ref), len(reply), len(knownReply))
	if len(ref) >= len(full) || len(knownReply) >= len(reply) {
		t.Fatal("references did not reduce stable wire size")
	}
}

func TestKnowledgeWireUnknownResponseReferenceCannotEstablishFacts(t *testing.T) {
	t.Parallel()
	merges := 0
	merge := func(Knowledge) error { merges++; return nil }
	if err := mergeKnowledgeResponse(Response{KnowledgeVersion: causal.Digest{2}}, causal.Digest{1}, merge, nil); !errors.Is(err, causal.ErrDependency) {
		t.Fatalf("unknown response reference accepted: %v", err)
	}
	if merges != 0 {
		t.Fatal("unknown reference established facts")
	}
	if err := mergeKnowledgeResponse(Response{KnowledgeVersion: causal.Digest{1}}, causal.Digest{1}, merge, nil); err != nil || merges != 0 {
		t.Fatal("known response reference unnecessarily merged facts")
	}
}

func TestKnowledgeWireConcurrentCallsAndRetriesKeepOneWriteEach(t *testing.T) {
	t.Parallel()
	_, nodes := meshFixture(t, 2)
	sender, receiver := nodes[1], nodes[0]
	const writers = 32
	start := make(chan struct{})
	failures := make(chan error, writers)
	var wait sync.WaitGroup
	for i := range writers {
		wait.Add(1)
		go func(i int) {
			defer wait.Done()
			<-start
			request := knowledgeWrite(fmt.Sprint(i))
			first, err := sender.call(context.Background(), receiver.Self.Host, request)
			if err != nil {
				failures <- err
				return
			}
			replay, err := sender.call(context.Background(), receiver.Self.Host, request)
			if err != nil {
				failures <- err
				return
			}
			if !first.Applied || replay.Applied || first.Mutation.Seq != replay.Mutation.Seq {
				failures <- fmt.Errorf("writer %d lost idempotence", i)
			}
		}(i)
	}
	close(start)
	wait.Wait()
	close(failures)
	for err := range failures {
		t.Error(err)
	}
	knowledgeAssertRows(t, receiver, writers)
	sender.knowledge.waitSync()
	version, err := sender.KnowledgeVersion()
	if err != nil {
		t.Fatal(err)
	}
	if !sender.knowledge.peerHas(receiver.Self.Host, version) || !receiver.knowledge.has(version) {
		t.Fatal("concurrent calls lost verified receipt or peer acknowledgement")
	}
	if len(receiver.knowledge.receipts) != 1 {
		t.Fatalf("same stable bundle retained %d receipts", len(receiver.knowledge.receipts))
	}
}
