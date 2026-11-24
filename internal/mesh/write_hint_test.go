package mesh

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/storage"
)

// hintNet delivers calls on the fixture network, records each write call as
// "host/hops", and can rewrite the AppliedBy of the next write ACK from one
// host: as if that disk had relayed the write to the disk named.
type hintNet struct {
	*network
	mu       sync.Mutex
	writes   []string
	rewrite  map[string]causal.Holder
	rewrites int
}

func (h *hintNet) Exchange(ctx context.Context, host string, r Request) (Response, error) {
	if r.Kind == "write" {
		h.mu.Lock()
		h.writes = append(h.writes, fmt.Sprintf("%s/%d", host, r.Hops))
		h.mu.Unlock()
	}
	out, err := h.network.Exchange(ctx, host, r)
	h.mu.Lock()
	defer h.mu.Unlock()
	if as, ok := h.rewrite[host]; ok && r.Kind == "write" && err == nil && h.rewrites > 0 {
		h.rewrites--
		out.AppliedBy = as
	}
	return out, err
}

func (h *hintNet) take() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := h.writes
	h.writes = nil
	return out
}

// TestEntryWriteFollowsAppliedByHint checks WRITE-HINT-1. node-1 is the entry
// and holds none of the zone; node-0 holds it. Once an ACK names another disk
// as the applier, the next entry write goes there directly; that disk, which
// holds nothing, relays to node-0 rather than accepting it; the ACK by node-0,
// the holder, retires the hint. A hinted disk that cannot be reached is
// forgotten, and the write reaches the holder in the same call.
func TestEntryWriteFollowsAppliedByHint(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	fixture, nodes := meshFixture(t, 3)
	holder, entry, other := nodes[0], nodes[1], nodes[2]
	net := &hintNet{network: fixture}
	for _, n := range nodes {
		n.Peers = net
	}
	send := func(at *Service, id string, hops int) Response {
		t.Helper()
		r := storage.Record{Collection: "0000000000000001", Location: "abc", ID: id, Metrics: []float64{1}}
		out, err := at.Handle(ctx, Request{Kind: "write", RequestID: id, Record: &r, Hops: hops, AsyncKnowledge: true})
		if err != nil {
			t.Fatalf("write %s: %v", id, err)
		}
		return out
	}
	write := func(id string) {
		t.Helper()
		if out := send(entry, id, 0); out.AppliedBy != holder.Self {
			t.Fatalf("write %s applied by %v, want the holder %v", id, out.AppliedBy, holder.Self)
		}
	}
	want := func(step string, calls ...string) {
		t.Helper()
		if got := net.take(); !slices.Equal(got, calls) {
			t.Fatalf("%s: write calls %v, want %v", step, got, calls)
		}
	}
	h0, h2 := holder.Self.Host, other.Self.Host

	// node-0 answers as if node-2 had applied: the entry learns node-2.
	net.rewrite, net.rewrites = map[string]causal.Holder{h0: other.Self}, 1
	send(entry, "w1", 0)
	want("learn", h0+"/1")
	// Hinted: straight to node-2, which holds nothing and relays to node-0.
	write("w2")
	want("follow the hint", h2+"/1", h0+"/2")
	// node-0, the holder, applied: the hint is gone.
	write("w3")
	want("hint retired by the holder's ACK", h0+"/1")

	// A hint to a disk that cannot be reached: dropped, holder in the same call.
	ghost := causal.Holder{VNode: "ghost", Host: "ghost", Storage: "ghost"}
	net.rewrite, net.rewrites = map[string]causal.Holder{h0: ghost}, 1
	send(entry, "w4", 0)
	want("learn ghost", h0+"/1")
	write("w5")
	want("unreachable hint", "ghost/1", h0+"/1")
	write("w6")
	want("hint dropped", h0+"/1")

	// node-2 learns ghost as an entry; a write that already travelled
	// (Hops > 0) ignores that hint and goes to the holder.
	net.rewrite, net.rewrites = map[string]causal.Holder{h0: ghost}, 1
	send(other, "w7", 0)
	want("node-2 learns ghost", h0+"/1")
	send(other, "w8", 1)
	want("relayed write", h0+"/2")
}
