package mesh

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

func TestHandoffToColdDrainingOrRetiredTargetAbortsCleanly(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, nodes := meshFixture(t, 2)
	nodes[1].VNode.ID = tree.ID{0, 1}
	for i, location := range []string{"0", "00", "000", tree.EncodeName(tree.ID{192})} {
		r := storage.Record{Collection: "0000000000000001", Location: location, ID: fmt.Sprintf("row-%d", i), Metrics: []float64{float64(i)}}
		if _, err := nodes[0].Write(ctx, "seed-"+r.ID, r); err != nil {
			t.Fatal(err)
		}
	}
	if err := nodes[1].Join(ctx); err != nil {
		t.Fatal(err)
	}
	if err := nodes[0].Sync(ctx, []string{nodes[1].Self.Host}); err != nil {
		t.Fatal(err)
	}

	// Start a cold drain on nodes[1]: its receiver is now closed.
	if _, err := nodes[1].Store.BeginColdDrain("cold-op-test", nodes[0].Self, storage.ColdLimits{}); err != nil {
		t.Fatal(err)
	}

	// Join and Rebalance on a draining vnode must stop instead of asking donors
	// to hand off regions to a closed receiver.
	if err := nodes[1].Join(ctx); !errors.Is(err, storage.ErrReceiverClosed) {
		t.Fatalf("draining Join: got %v, want ErrReceiverClosed", err)
	}
	if err := nodes[1].Rebalance(ctx); err != nil {
		t.Fatalf("draining Rebalance: got %v, want nil", err)
	}

	// Simulate an in-flight handoff RPC arriving at donor nodes[0] for draining
	// target nodes[1]: donor begins the transfer, gets ErrReceiverClosed from
	// nodes[1], aborts cleanly, and leaves zero open/frozen transfers.
	state, err := nodes[0].Store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	auth, err := state.Authority()
	if err != nil {
		t.Fatal(err)
	}
	leaves, err := auth.Leaves(tree.Region{})
	if err != nil {
		t.Fatal(err)
	}
	var donorToken causal.Token
	var donorRegion tree.Region
	for _, tok := range leaves {
		g, err := auth.Grant(tok)
		if err == nil && g.Holder == nodes[0].Self {
			donorToken, donorRegion = tok, g.Region
			break
		}
	}
	if donorToken == (causal.Token{}) {
		t.Fatal("expected a donor token on nodes[0]")
	}
	const op = "handoff:race-with-cold-drain"
	err = nodes[0].handoff(ctx, Request{
		Kind:        "handoff",
		Operation:   op,
		Token:       donorToken,
		Region:      donorRegion,
		Target:      nodes[1].Self,
		TargetVNode: nodes[1].VNode,
	})
	if !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("handoff to draining target: got %v, want storage.ErrConflict", err)
	}
	frozen, err := nodes[0].Store.FrozenOutgoing()
	if err != nil || len(frozen) != 0 {
		t.Fatalf("donor left frozen transfers after abort: %v %v", frozen, err)
	}
	after, err := nodes[0].Store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	if _, still := after.Transfers[op]; still {
		t.Fatalf("aborted transfer %q still present in CausalState", op)
	}
	if err := nodes[0].Resume(ctx); err != nil {
		t.Fatalf("donor Resume after abort: %v", err)
	}
	// Donor remains writable on its owned keyspace.
	if _, err := nodes[0].Write(ctx, "post-abort-write", storage.Record{
		Collection: "0000000000000001", Location: "00", ID: "after-abort", Metrics: []float64{42},
	}); err != nil {
		t.Fatalf("donor write after abort failed: %v", err)
	}
}

func TestResumeAbortsUnemittedTransferToRetiredTarget(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, nodes := meshFixture(t, 2)
	nodes[1].VNode.ID = tree.ID{0, 1}
	for i, location := range []string{"0", "00", tree.EncodeName(tree.ID{192})} {
		r := storage.Record{Collection: "0000000000000001", Location: location, ID: fmt.Sprintf("r-%d", i), Metrics: []float64{float64(i)}}
		if _, err := nodes[0].Write(ctx, "seed-"+r.ID, r); err != nil {
			t.Fatal(err)
		}
	}
	if err := nodes[1].Join(ctx); err != nil {
		t.Fatal(err)
	}
	if err := nodes[0].Sync(ctx, []string{nodes[1].Self.Host}); err != nil {
		t.Fatal(err)
	}

	// Complete a real cold fold of nodes[1] into nodes[0], retiring nodes[1].
	if err := nodes[1].Compact(ctx, ColdConfig{}); err != nil {
		t.Fatal(err)
	}

	// A late handoff RPC targeting the retired vnode must be rejected upfront.
	state, err := nodes[0].Store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	auth, err := state.Authority()
	if err != nil {
		t.Fatal(err)
	}
	leaves, err := auth.Leaves(tree.Region{})
	if err != nil {
		t.Fatal(err)
	}
	var tok causal.Token
	var reg tree.Region
	for _, leaf := range leaves {
		g, e := auth.Grant(leaf)
		if e == nil && g.Holder == nodes[0].Self {
			tok, reg = leaf, g.Region
			break
		}
	}
	_, err = nodes[0].Handle(ctx, Request{
		Kind:        "handoff",
		Operation:   "handoff:late-after-retire",
		Token:       tok,
		Region:      reg,
		Target:      nodes[1].Self,
		TargetVNode: nodes[1].VNode,
	})
	if !errors.Is(err, causal.ErrConflict) {
		t.Fatalf("late handoff to retired vnode: got %v, want causal.ErrConflict", err)
	}

	// Even if an un-emitted transfer to the retired vnode was already persisted
	// on disk (e.g. opened before retirement gossip arrived), Resume aborts it.
	const staleOp = "handoff:persisted-before-retire"
	if _, err := nodes[0].Store.BeginCausal(ctx, staleOp, tok, nodes[1].Self, reg); err != nil {
		t.Fatal(err)
	}
	if err := nodes[0].Resume(ctx); err != nil {
		t.Fatalf("Resume with stale transfer to retired target: %v", err)
	}
	after, err := nodes[0].Store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	if _, still := after.Transfers[staleOp]; still {
		t.Fatalf("Resume did not abort stale transfer %q to retired target", staleOp)
	}
}

func TestAbortCausalRefusesAfterEmit(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, nodes := meshFixture(t, 2)
	nodes[1].VNode.ID = tree.ID{0, 1}
	if _, err := nodes[0].Write(ctx, "w1", storage.Record{
		Collection: "0000000000000001", Location: "00", ID: "id1", Metrics: []float64{1},
	}); err != nil {
		t.Fatal(err)
	}
	state, err := nodes[0].Store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	auth, err := state.Authority()
	if err != nil {
		t.Fatal(err)
	}
	leaves, err := auth.Leaves(tree.Region{})
	if err != nil {
		t.Fatal(err)
	}
	tok := leaves[0]
	grant, err := auth.Grant(tok)
	if err != nil {
		t.Fatal(err)
	}

	// Emitted region certificate must NEVER be aborted (AUTH-1 / AUTH-2).
	const op = "handoff:emitted-cannot-abort"
	if _, err := nodes[0].Store.BeginCausal(ctx, op, tok, nodes[1].Self, grant.Region); err != nil {
		t.Fatal(err)
	}
	if _, err := nodes[0].Store.ForceFreezeRegion(op); err != nil {
		t.Fatal(err)
	}
	// Mark the single zone as transferred via FreezeZones + EmitZones and check refusal.
	zones, err := nodes[0].Store.TransferZones(op)
	if err != nil || len(zones) == 0 {
		t.Fatalf("TransferZones: %v len=%d", err, len(zones))
	}
	if _, err := nodes[0].Store.FreezeZones(op, []tree.ZoneKey{zones[0].Zone}); err != nil {
		t.Fatal(err)
	}
	if _, err := nodes[0].Store.EmitZoneTransfers(op, []tree.ZoneKey{zones[0].Zone}); err != nil {
		t.Fatal(err)
	}
	if err := nodes[0].Store.AbortCausal(op); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("AbortCausal after EmitZoneTransfers: got %v, want ErrConflict", err)
	}
}
