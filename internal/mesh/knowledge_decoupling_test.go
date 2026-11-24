package mesh

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// Hold BOTH frame builders, including on a cache miss. Completing the write
// while those locks remain held is the assertion; this is not a latency bench.
func TestWriteDoesNotBuildKnowledgeOnCacheMiss(t *testing.T) {
	for _, primed := range []bool{false, true} {
		t.Run(fmt.Sprint(primed), func(t *testing.T) {
			net, nodes := meshFixture(t, 2)
			sender, receiver := nodes[1], nodes[0]
			if primed {
				for _, s := range nodes {
					if _, err := s.KnowledgeVersion(); err != nil {
						t.Fatal(err)
					}
					// A frame for an older facts stamp must not trigger rebuilding.
					s.knowledge.mu.Lock()
					s.knowledge.stamp = causal.Digest{}
					s.knowledge.mu.Unlock()
				}
			}
			sender.knowledge.build.Lock()
			defer sender.knowledge.build.Unlock()
			receiver.knowledge.build.Lock()
			defer receiver.knowledge.build.Unlock()
			sender.Peers = net
			done := make(chan error, 1)
			go func() {
				out, err := sender.call(context.Background(), receiver.Self.Host, knowledgeWrite("no-build"))
				if err == nil && (!out.Applied || !out.AsyncKnowledge || out.hasKnowledge()) {
					err = fmt.Errorf("not a compact committed reply: %+v", out)
				}
				done <- err
			}()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("write waited for a frame builder")
			}
			// Close must cancel a worker waiting for the still-held builder.
			closed := make(chan struct{})
			go func() { sender.Close(); close(closed) }()
			select {
			case <-closed:
			case <-time.After(2 * time.Second):
				t.Fatal("Close waited for the frame builder")
			}
			knowledgeAssertRows(t, receiver, 1)
		})
	}
}

func TestWritePreservesResultWithoutMergingLegacyReply(t *testing.T) {
	t.Parallel()
	_, nodes := meshFixture(t, 2)
	sender, receiver := nodes[1], nodes[0]
	k, err := receiver.Knowledge(nil)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := makeKnowledgeFrame(k)
	if err != nil {
		t.Fatal(err)
	}
	// A legacy response's merge would wait forever. Dedicated exchanges are
	// blocked separately and are cancelled during cleanup.
	sender.knowledge.merging = map[causal.Digest]*merge{frame.version: {done: make(chan struct{})}}
	sender.Peers = transportFunc(func(ctx context.Context, _ string, r Request) (Response, error) {
		if r.Kind == "exchange" {
			<-ctx.Done()
			return Response{}, ctx.Err()
		}
		out, err := receiver.Handle(ctx, r)
		out.Knowledge, out.KnowledgeVersion = k, frame.version
		return out, err
	})
	done := make(chan error, 1)
	go func() {
		out, err := sender.call(context.Background(), receiver.Self.Host, knowledgeWrite("legacy-ack"))
		if err == nil && !out.Applied {
			err = errors.New("write not committed")
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("write waited for legacy metadata merge")
	}
}

func TestKnowledgeSyncConcurrencyAndShutdownAreBounded(t *testing.T) {
	t.Parallel()
	_, nodes := meshFixture(t, 1)
	s := nodes[0]
	var active, peak atomic.Int64
	s.Peers = transportFunc(func(ctx context.Context, _ string, _ Request) (Response, error) {
		n := active.Add(1)
		defer active.Add(-1)
		for old := peak.Load(); n > old && !peak.CompareAndSwap(old, n); old = peak.Load() {
		}
		<-ctx.Done()
		return Response{}, ctx.Err()
	})
	for i := range 100 {
		s.syncKnowledgeAsync(fmt.Sprintf("peer-%d", i))
	}
	s.knowledge.mu.Lock()
	count := len(s.knowledge.syncing)
	s.knowledge.mu.Unlock()
	if count != knowledgeSyncLimit {
		t.Fatalf("scheduled %d workers, want %d", count, knowledgeSyncLimit)
	}
	s.Close()
	if active.Load() != 0 || peak.Load() > knowledgeSyncLimit {
		t.Fatalf("workers after Close=%d peak=%d", active.Load(), peak.Load())
	}
	s.syncKnowledgeAsync("after-close")
	s.knowledge.mu.Lock()
	defer s.knowledge.mu.Unlock()
	if len(s.knowledge.syncing) != 0 {
		t.Fatal("shutdown left or started a worker")
	}
}

func TestKnowledgeSyncCloseCancelsMergeFollower(t *testing.T) {
	t.Parallel()
	_, nodes := meshFixture(t, 1)
	s := nodes[0]
	k, err := s.Knowledge(nil)
	if err != nil {
		t.Fatal(err)
	}
	f, err := makeKnowledgeFrame(k)
	if err != nil {
		t.Fatal(err)
	}
	s.knowledge.merging = map[causal.Digest]*merge{f.version: {done: make(chan struct{})}}
	called := make(chan struct{})
	s.Peers = transportFunc(func(ctx context.Context, _ string, _ Request) (Response, error) {
		close(called)
		return Response{Knowledge: k, KnowledgeVersion: f.version}, nil
	})
	s.syncKnowledgeAsync("peer")
	<-called
	done := make(chan struct{})
	go func() { s.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Close waited for another RPC's metadata merge")
	}
}

func TestCompactWriteDoesNotAuthorizeUninstalledReceiver(t *testing.T) {
	t.Parallel()
	_, nodes := meshFixture(t, 2)
	// Prevent forwarding to the real holder: this test checks local authority.
	nodes[1].Peers = transportFunc(func(context.Context, string, Request) (Response, error) {
		return Response{}, storage.ErrNotReady
	})
	r := knowledgeWrite("no-authority")
	r.AsyncKnowledge = true
	out, err := nodes[1].Handle(context.Background(), r)
	if err == nil || out.Applied || out.Mutation.Seq != 0 || out.hasKnowledge() || !out.AsyncKnowledge {
		t.Fatalf("compact write bypassed authority or returned global facts: out=%+v err=%v", out, err)
	}
	knowledgeAssertRows(t, nodes[1], 0)
}

func TestWriterReturnsACKWithoutMergingLegacyKnowledge(t *testing.T) {
	t.Parallel()
	net, nodes := meshFixture(t, 1)
	w, err := NewWriter(context.Background(), net, []string{nodes[0].Self.Host})
	if err != nil {
		t.Fatal(err)
	}
	w.peers = transportFunc(func(ctx context.Context, host string, r Request) (Response, error) {
		out, err := net.Exchange(ctx, host, r)
		// Ignore optional legacy metadata after success. It must not turn a
		// committed write into an error or mutate the client's verified view.
		out.Knowledge = Knowledge{Genesis: causal.Genesis{Cluster: "other"}}
		out.KnowledgeVersion = causal.Digest{99}
		return out, err
	})
	before := w.Stats().Digest
	r := *knowledgeWrite("writer-ack").Record
	out, err := w.Write(context.Background(), "writer-ack", r)
	if err != nil || !out.Applied || w.Stats().Digest != before {
		t.Fatalf("legacy metadata changed ACK or view: applied=%v err=%v", out.Applied, err)
	}
}

func TestWriterACKRoutesAreExactAndBounded(t *testing.T) {
	t.Parallel()
	net, nodes := meshFixture(t, 1)
	w, err := NewWriter(context.Background(), net, []string{nodes[0].Self.Host})
	if err != nil {
		t.Fatal(err)
	}
	a := nodes[0].Self
	b := causal.Holder{VNode: "other", Host: "other", Storage: "other-disk"}
	parent := storage.Record{Collection: "0000000000000000", Location: "0"}
	child := storage.Record{Collection: parent.Collection, Location: "00"}
	p, _ := tree.NewZoneKey(parent.Collection, parent.Location)
	c, _ := tree.NewZoneKey(child.Collection, child.Location)
	if p.ID != c.ID {
		t.Fatal("fixture must use coincident routing addresses")
	}
	w.rememberRoute(parent, a)
	w.rememberRoute(child, b)
	for _, test := range []struct {
		r storage.Record
		h causal.Holder
	}{{parent, a}, {child, b}} {
		if got, err := w.route(test.r); err != nil || got != test.h {
			t.Fatalf("distinct zone routes aliased: got=%v err=%v", got, err)
		}
	}
	for i := range knowledgePeerLimit + 1 {
		w.rememberRoute(storage.Record{Collection: fmt.Sprintf("%016d", i), Location: "1"}, a)
	}
	if len(w.routes.m) != knowledgePeerLimit || len(w.routes.order) != knowledgePeerLimit {
		t.Fatalf("route cache unbounded: entries=%d order=%d", len(w.routes.m), len(w.routes.order))
	}
}

func TestWriterACKDoesNotWaitForMetadataMergeLock(t *testing.T) {
	t.Parallel()
	net, nodes := meshFixture(t, 1)
	w, err := NewWriter(context.Background(), net, []string{nodes[0].Self.Host})
	if err != nil {
		t.Fatal(err)
	}
	w.mergeMu.Lock()
	defer w.mergeMu.Unlock()
	done := make(chan error, 1)
	go func() {
		_, err := w.Write(context.Background(), "writer-no-merge", *knowledgeWrite("writer-no-merge").Record)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("writer waited for a control-plane merge")
	}
}

// Once a lot is frozen, its mirror/stage/install must complete even when
// neither peer can rebuild global Knowledge. The first installed lot is probed
// while the builders are still held; the donor must already refuse writes.
func TestPreparedCutoverDoesNotBuildKnowledge(t *testing.T) {
	net, source, target := streamFixture(t, 128)
	var once sync.Once
	var unlockOnce sync.Once
	var held atomic.Bool
	var installed atomic.Int64
	unlock := func() {
		unlockOnce.Do(func() {
			if held.Load() {
				source.knowledge.build.Unlock()
				target.knowledge.build.Unlock()
			}
		})
	}
	defer unlock()
	source.Peers = transportFunc(func(ctx context.Context, host string, r Request) (Response, error) {
		if r.Kind == "preload" || r.AsyncKnowledge && r.Kind == "mirror" {
			once.Do(func() {
				source.knowledge.build.Lock()
				target.knowledge.build.Lock()
				held.Store(true)
			})
		}
		out, err := net.Exchange(ctx, host, r)
		if r.AsyncKnowledge && out.hasKnowledge() {
			return out, errors.New("prepared lot carried reply Knowledge")
		}
		if r.Kind == "install-zone" && err == nil {
			n := installed.Add(1)
			if !r.AsyncKnowledge || r.Knowledge != nil {
				return out, errors.New("install did not use prepared dependencies")
			}
			if n > 1 {
				return out, nil
			}
			z := r.ZoneTransfers[0].Zone
			rec := storage.Record{Collection: z.Collection, Location: z.Location, ID: "immediate"}
			ack, e := target.Handle(ctx, Request{Kind: "write", AsyncKnowledge: true, RequestID: "immediate", Record: &rec})
			if e == nil && (!ack.AppliedLocally || ack.hasKnowledge()) {
				e = errors.New("receiver not immediately writable")
			}
			if e == nil {
				_, _, e = source.Store.Apply("forbidden-donor", rec)
				if errors.Is(e, storage.ErrNotOwner) || errors.Is(e, storage.ErrFrozen) || errors.Is(e, storage.ErrNotReady) {
					e = nil // source is fenced; receiver is the only writer
				} else if e == nil {
					e = errors.New("donor still writable")
				}
			}
			if e != nil {
				return out, e
			}
		}
		if r.Kind == "install" {
			unlock()
		}
		return out, err
	})
	done := make(chan error, 1)
	go func() { done <- target.Join(context.Background()) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		unlock()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
		t.Fatal("frozen lot waited for global Knowledge")
	}
	if !held.Load() || installed.Load() < 2 {
		t.Fatal("test did not exercise a prepared cutover")
	}
}

func TestCompletedHandoffWritesWhileFinalKnowledgeExchangeWaits(t *testing.T) {
	t.Parallel()
	net, source, target := streamFixture(t, 64)
	var consolidated atomic.Bool
	var zone tree.ZoneKey
	reached, release := make(chan struct{}), make(chan struct{})
	var once, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	barrierTransport := transportFunc(func(ctx context.Context, host string, r Request) (Response, error) {
		if r.Kind == "exchange" && consolidated.Load() {
			once.Do(func() { close(reached) })
			select {
			case <-release:
			case <-ctx.Done():
				return Response{}, ctx.Err()
			}
		}
		out, err := net.Exchange(ctx, host, r)
		if r.Kind == "install-zone" && err == nil {
			zone = r.ZoneTransfers[0].Zone
		}
		if r.Kind == "install" && err == nil {
			consolidated.Store(true)
		}
		return out, err
	})
	source.Peers, target.Peers = barrierTransport, barrierTransport
	done := make(chan error, 1)
	go func() { done <- target.Join(context.Background()) }()
	select {
	case <-reached:
	case err := <-done:
		t.Fatalf("join ended before the final exchange barrier: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("final exchange not reached")
	}
	r := storage.Record{Collection: zone.Collection, Location: zone.Location, ID: "during-final-exchange"}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, err := source.Handle(ctx, Request{Kind: "write", AsyncKnowledge: true, RequestID: r.ID, Record: &r})
	if err != nil || !out.Applied || out.AppliedBy != target.Self || out.hasKnowledge() {
		t.Fatalf("write waited for final Knowledge: applied=%v err=%v", out.Applied, err)
	}
	unblock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// Measured across a real JSON boundary: data copy must not rebundle growing
// membership/proofs per lot. Knowledge is exchanged at the handoff boundaries.
func TestGranularCopyAmortizesKnowledgeAcrossLots(t *testing.T) {
	net, source, target := streamFixture(t, 512)
	wire := &knowledgeJSONTransport{net: net}
	source.Peers, target.Peers = wire, wire
	if err := target.Join(context.Background()); err != nil {
		t.Fatal(err)
	}
	var knowledgeBytes, dataBytes, lots int
	for _, request := range wire.requests {
		if request.Knowledge != nil {
			raw, _ := json.Marshal(request.Knowledge)
			knowledgeBytes += len(raw)
		}
		if request.Kind == "preload" {
			lots++
			raw, _ := json.Marshal(request.Transfer.Snapshots)
			dataBytes += len(raw)
			if request.Knowledge != nil || !request.AsyncKnowledge {
				t.Fatal("preload carried global Knowledge")
			}
		}
	}
	for _, response := range wire.responses {
		if response.hasKnowledge() {
			raw, _ := json.Marshal(response.Knowledge)
			knowledgeBytes += len(raw)
		}
	}
	t.Logf("lots=%d data_bytes=%d global_knowledge_bytes=%d ratio=%.4f", lots, dataBytes, knowledgeBytes, float64(knowledgeBytes)/float64(dataBytes))
	if lots < 2 || dataBytes == 0 || knowledgeBytes >= dataBytes/4 {
		t.Fatal("global Knowledge not amortized over transfer")
	}
}

func TestFailedCutoverReportsHoldAndShrinksNextLot(t *testing.T) {
	net, source, target := streamFixture(t, 32)
	source.FlipUnitZones = 32
	state, err := source.Store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	offer, err := source.Store.BeginCausal(context.Background(), "failed-lot", state.Genesis.Token(), target.Self, tree.Region{})
	if err != nil {
		t.Fatal(err)
	}
	states, err := source.Store.TransferZones("failed-lot")
	if err != nil {
		t.Fatal(err)
	}
	var keys []tree.ZoneKey
	for _, st := range states {
		keys = append(keys, st.Zone)
	}
	source.Peers = transportFunc(func(ctx context.Context, host string, r Request) (Response, error) {
		if r.Kind == "stage-zone" {
			time.Sleep(20 * time.Millisecond)
			return Response{}, context.DeadlineExceeded
		}
		return net.Exchange(ctx, host, r)
	})
	progress := newTransferProgress("failed-lot")
	sizer := newAdaptiveUnit(0)
	sizer.goal = time.Millisecond
	err = source.flipUnit(context.Background(), offer, keys, &flipKnown{known: map[string]uint64{}}, progress, sizer)
	if err == nil {
		t.Fatal("expected cutover failure")
	}
	if progress.hold < 20*time.Millisecond || progress.zones != 0 || sizer.Current() != 32 {
		t.Fatalf("failed lot omitted: hold=%s zones=%d size=%d", progress.hold, progress.zones, sizer.Current())
	}
	if _, err := source.Store.Write("must-still-be-fenced", storage.Record{Collection: keys[0].Collection, Location: keys[0].Location, ID: "new"}); !errors.Is(err, storage.ErrFrozen) {
		t.Fatalf("failure silently reopened durable fence: %v", err)
	}
}

func TestCloseCancelsHandoffBeforeClosingItsStore(t *testing.T) {
	net, source, target := streamFixture(t, 32)
	reached := make(chan struct{})
	var once sync.Once
	source.Peers = transportFunc(func(ctx context.Context, host string, r Request) (Response, error) {
		if r.Kind == "stage-zone" {
			once.Do(func() { close(reached) })
			<-ctx.Done()
			return Response{}, ctx.Err()
		}
		return net.Exchange(ctx, host, r)
	})
	joined := make(chan error, 1)
	go func() { joined <- target.Join(context.Background()) }()
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("frozen stage not reached")
	}
	closed := make(chan struct{})
	go func() { source.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Close left a background handoff alive")
	}
	select {
	case err := <-joined:
		if err == nil {
			t.Fatal("canceled handoff reported success")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handoff caller was not released")
	}
	source.jobs.mu.Lock()
	remaining := len(source.jobs.jobs)
	source.jobs.mu.Unlock()
	if remaining != 0 {
		t.Fatal("job retained after Close")
	}
	states, err := source.Store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	for op := range states.Transfers {
		zones, err := source.Store.TransferZones(op)
		if err != nil {
			t.Fatal(err)
		}
		for _, z := range zones {
			if z.Frozen && !z.Transferred {
				if _, err := source.Store.Write("must-remain-frozen", storage.Record{Collection: z.Zone.Collection, Location: z.Zone.Location, ID: "probe"}); !errors.Is(err, storage.ErrFrozen) {
					t.Fatalf("shutdown reopened authority: %v", err)
				}
				return
			}
		}
	}
	t.Fatal("test did not preserve a durable frozen zone")
}
