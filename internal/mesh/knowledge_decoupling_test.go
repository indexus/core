package mesh

import (
	"context"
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
		if r.AsyncKnowledge && (r.Kind == "stage-zone" || r.Kind == "mirror") {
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
			unlock()
			if e != nil {
				return out, e
			}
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
		t.Fatal("frozen lot waited for global Knowledge")
	}
	if !held.Load() || installed.Load() == 0 {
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
	source.Peers = transportFunc(func(ctx context.Context, host string, r Request) (Response, error) {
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
