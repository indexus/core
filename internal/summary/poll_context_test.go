package summary

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/tree"
)

type cancelPollTransport struct {
	cancel    context.CancelFunc
	deadline  time.Time
	calls     int
	inherited bool
	cancelled bool
}

func (p *cancelPollTransport) Exchange(ctx context.Context, _ string, _ mesh.Request) (mesh.Response, error) {
	p.calls++
	deadline, ok := ctx.Deadline()
	p.inherited = ok && deadline.Equal(p.deadline)
	p.cancel()
	p.cancelled = errors.Is(ctx.Err(), context.Canceled)
	// Even a transport returning a successful late response cannot turn the
	// caller's cancelled reconciliation into success.
	return mesh.Response{}, nil
}

func TestPollHostInheritsCallerBudgetAndRejectsLateSuccess(t *testing.T) {
	// The caller's deadline is earlier than the RPC's own ten-second cap.
	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	deadline, _ := ctx.Deadline()
	peers := &cancelPollTransport{cancel: stop, deadline: deadline}
	mark := New(&mesh.Service{Peers: peers}, 1, Hooks{})
	if err := mark.PollHost(ctx, "unavailable"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled poll returned %v", err)
	}
	if peers.calls != 1 || !peers.inherited || !peers.cancelled {
		t.Fatalf("poll detached its caller: %+v", peers)
	}
}

func TestPollRemoteHostsStopsAfterCallerCancellation(t *testing.T) {
	parent := describedService(t, "poll-parent", nil)
	initCluster(t, parent)
	var members []causal.Member
	for i, name := range []string{"poll-child-a", "poll-child-b"} {
		child := describedService(t, name, nil)
		child.VNode.ID = tree.ID{byte(i + 2)}
		members = append(members, causal.Member{VNode: child.VNode, Endpoint: child.Self})
	}
	if err := parent.Store.MergeMembership(causal.MembershipDelta{Members: members}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	peers := &cancelPollTransport{cancel: cancel, deadline: deadline}
	parent.Peers = peers
	mark := New(parent, 1, Hooks{})
	if err := mark.PollRemoteHosts(ctx, true); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled reconciliation returned %v", err)
	}
	if peers.calls != 1 {
		t.Fatalf("continued polling after cancellation: %d RPCs", peers.calls)
	}
}
