package mesh

import (
	"context"
	"testing"

	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// TestREPL4_FallbackWriteRepairAndConvergence exercises partition fallback
// writes on a non-owner replica, deterministic merge on repair via
// convergent.Wins, and shadow catch-up after repair.
func TestREPL4_FallbackWriteRepairAndConvergence(t *testing.T) {
	t.Parallel()
	net, nodes := meshFixture(t, 3)
	ctx := context.Background()
	for _, n := range nodes[1:] {
		if err := n.Join(ctx); err != nil {
			t.Fatal(err)
		}
	}
	hosts := make([]string, len(nodes))
	for i, n := range nodes {
		hosts[i] = n.Self.Host
	}
	for _, n := range nodes {
		if err := n.Sync(ctx, hosts); err != nil {
			t.Fatal(err)
		}
	}

	// Owner writes k1 and syncs shadow copies to R(z).
	r1 := storage.Record{Collection: "Collection000000", Location: "aa", ID: "k1", Metrics: []float64{10}}
	if _, err := nodes[0].Write(ctx, "req-owner-1", r1); err != nil {
		t.Fatal(err)
	}
	for _, n := range nodes {
		if err := n.Replicate(ctx); err != nil {
			t.Fatal(err)
		}
	}

	z, err := tree.NewZoneKey("Collection000000", "aa")
	if err != nil {
		t.Fatal(err)
	}
	routing, err := nodes[0].Store.CausalRouting()
	if err != nil {
		t.Fatal(err)
	}
	ownerHolder, err := routing.Route(z.ID)
	if err != nil {
		t.Fatal(err)
	}
	var replica *Service
	for _, m := range replicas(routing, z, machineOf) {
		if m != ownerHolder {
			replica = net.nodes[m.Host]
			break
		}
	}
	if replica == nil {
		t.Fatal("expected a non-owner replica in R(z)")
	}

	// Partition: replica accepts fallback writes for k1 and new key k2.
	r1Fb := storage.Record{Collection: "Collection000000", Location: "aa", ID: "k1", Metrics: []float64{99}}
	res1, err := replica.Handle(ctx, Request{Kind: KindFallbackWrite, Owner: ownerHolder, RequestID: "fb-1", Record: &r1Fb})
	if err != nil || res1.FallbackEntry == nil || res1.FallbackEntry.Ver != 2 {
		t.Fatalf("fallback write k1: res=%+v err=%v", res1, err)
	}
	r2Fb := storage.Record{Collection: "Collection000000", Location: "aa", ID: "k2", Metrics: []float64{7}}
	if _, err := replica.Handle(ctx, Request{Kind: KindFallbackWrite, Owner: ownerHolder, RequestID: "fb-2", Record: &r2Fb}); err != nil {
		t.Fatal(err)
	}

	// Heal: replica repairs onto owner, clears fallback log, and shadow catches up.
	if err := replica.RepairFallback(ctx, ownerHolder, z); err != nil {
		t.Fatal(err)
	}
	if left, err := replica.Store.FallbackEntries(z); err != nil || len(left) != 0 {
		t.Fatalf("fallback entries after repair: len=%d err=%v", len(left), err)
	}
	ownerSvc := net.nodes[ownerHolder.Host]
	snap, err := ownerSvc.Store.Snapshot(z)
	if err != nil || len(snap.Records) != 2 {
		t.Fatalf("owner snapshot after repair: %+v err=%v", snap, err)
	}
	vals := map[string]float64{}
	for _, r := range snap.Records {
		vals[r.ID] = r.Metrics[0]
	}
	if vals["k1"] != 99 || vals["k2"] != 7 {
		t.Fatalf("merged values = %v, want k1=99 k2=7", vals)
	}

	if err := ownerSvc.Replicate(ctx); err != nil {
		t.Fatal(err)
	}
	if seq, ok, err := replica.Store.ShadowSeq(ownerHolder, z); err != nil || !ok || seq != snap.Seq {
		t.Fatalf("shadow seq after repair = (%d, %v, %v), want %d", seq, ok, err, snap.Seq)
	}
}
