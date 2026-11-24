package mesh

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
)

func TestSummaryRPCDoesNotBuildGlobalKnowledgeWithMatchingRouting(t *testing.T) {
	_, nodes := meshFixture(t, 2)
	sender, receiver := nodes[1], nodes[0]
	sender.knowledge.build.Lock()
	defer sender.knowledge.build.Unlock()
	receiver.knowledge.build.Lock()
	defer receiver.knowledge.build.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for _, kind := range []string{KindSummaryGet, KindSummaryContribute} {
		out, err := sender.call(ctx, receiver.Self.Host, Request{Kind: kind})
		if err != nil || out.hasKnowledge() || !out.AsyncKnowledge || out.RoutingDigest == (causal.Digest{}) {
			t.Fatalf("summary built Knowledge: %+v %v", out, err)
		}
	}
}

func TestSummaryRoutingMismatchRefusesUntilAsynchronousRepair(t *testing.T) {
	_, nodes := meshFixture(t, 3)
	sender, receiver := nodes[1], nodes[2]
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := sender.Join(ctx); err != nil {
		t.Fatal(err)
	}
	// The unrelated observer has not learned sender's activation yet.
	sender.knowledge.build.Lock()
	receiver.knowledge.build.Lock()
	locked := true
	defer func() {
		if locked {
			sender.knowledge.build.Unlock()
			receiver.knowledge.build.Unlock()
		}
	}()
	out, err := sender.call(ctx, receiver.Self.Host, Request{Kind: KindSummaryContribute})
	if !errors.Is(err, causal.ErrDependency) || out.hasKnowledge() || !out.AsyncKnowledge {
		t.Fatalf("mismatch accepted: %+v %v", out, err)
	}
	sender.knowledge.build.Unlock()
	receiver.knowledge.build.Unlock()
	locked = false
	if _, err := sender.call(ctx, receiver.Self.Host, Request{Kind: "exchange"}); err != nil {
		t.Fatal(err)
	}
	if out, err := sender.call(ctx, receiver.Self.Host, Request{Kind: KindSummaryContribute}); err != nil || out.hasKnowledge() {
		t.Fatalf("repaired summary: %+v %v", out, err)
	}
}

func TestSummaryLegacyFallbackKeepsValidatedBidirectionalExchange(t *testing.T) {
	net, nodes := meshFixture(t, 3)
	sender, receiver := nodes[1], nodes[2]
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := sender.Join(ctx); err != nil {
		t.Fatal(err)
	}
	calls := 0
	sender.Peers = transportFunc(func(ctx context.Context, host string, r Request) (Response, error) {
		if summaryRPC(r.Kind) {
			calls++
			r.RoutingDigest = causal.Digest{}
			r.AsyncKnowledge = false // old receiver ignores the new projection hint
		}
		return net.Exchange(ctx, host, r)
	})
	if _, err := sender.call(ctx, receiver.Self.Host, Request{Kind: KindSummaryGet}); err != nil {
		t.Fatal(err)
	}
	a, _ := sender.Store.CausalRouting()
	b, _ := receiver.Store.CausalRouting()
	// Initial compact call, then legacy repair: a retained receipt may be
	// probed and refused before the complete packet (at most one extra RPC).
	if calls < 2 || calls > 3 || a.RoutingDigest() != b.RoutingDigest() {
		t.Fatalf("legacy route not repaired: calls=%d", calls)
	}
}
