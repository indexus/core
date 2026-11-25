package mesh

import (
	"context"
	"errors"
	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
	"sync/atomic"
	"testing"
	"time"
)

// An unavailable incoming source must not suppress an independent durable decision.
func TestIncomingFailureDoesNotStarveIndependentOutgoing(t *testing.T) {
	net, nodes := meshFixture(t, 3)
	a, b, c := nodes[0], nodes[1], nodes[2]
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	state, e := a.Store.CausalState()
	if e != nil {
		t.Fatal(e)
	}
	if e = a.handoff(ctx, Request{Kind: "handoff", Input: state.Genesis.Right().ID, Target: b.Self, Region: tree.Region{Mask: tree.ID{128}, Value: tree.ID{128}}}); e != nil {
		t.Fatal(e)
	}
	sa, e := a.Store.CausalState()
	if e != nil {
		t.Fatal(e)
	}
	sb, e := b.Store.CausalState()
	if e != nil {
		t.Fatal(e)
	}
	var ar, br causal.Right
	for _, r := range sa.Permissions.Native {
		ar = r
		break
	}
	for _, r := range sb.Permissions.Native {
		br = r
		break
	}
	if !ar.Valid() || !br.Valid() {
		t.Fatal("missing disjoint native rights")
	}
	confirmedTransfer(t, a, b, ar.ID, ar.Region)
	outgoing := confirmedTransfer(t, b, c, br.ID, br.Region)
	incomingFailure := errors.New("diagnostic: incoming source unavailable")
	var outgoingCalls atomic.Int64
	b.Peers = transportFunc(func(ctx context.Context, host string, r Request) (Response, error) {
		if host == a.Self.Host && r.Kind == "handoff" {
			return Response{}, incomingFailure
		}
		if host == c.Self.Host {
			outgoingCalls.Add(1)
		}
		return net.Exchange(ctx, host, r)
	})
	e = b.Resume(ctx)
	if !errors.Is(e, incomingFailure) {
		t.Fatalf("incoming failure absent: %v", e)
	}
	if outgoingCalls.Load() == 0 {
		t.Fatal("incoming failure starved independent outgoing recovery")
	}
	after, e := b.Store.CausalState()
	if e != nil {
		t.Fatal(e)
	}
	if after.Transfers[outgoing.Cession.ID].Phase != causal.TransferInstalled {
		t.Fatal("outgoing did not finish despite independent healthy receiver")
	}

}
