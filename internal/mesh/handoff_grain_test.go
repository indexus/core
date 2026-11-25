package mesh

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/testkit"
	"github.com/indexus/go-indexus-core/internal/tree"
)

func TestHandoffGrainMovesFreshAddressesBeforeWholeJoin(t *testing.T) {
	_, source, target := streamFixture(t, 1024)
	ctx := context.Background()
	state, _ := source.Store.CausalState()
	request := Request{Kind: "handoff", Operation: "grain", Subdivide: true, Token: state.Genesis.Token(), Target: target.Self, Region: tree.Region{}}
	source.knowledge.build.Lock()
	target.knowledge.build.Lock()
	var unlockOnce sync.Once
	unlock := func() { unlockOnce.Do(func() { source.knowledge.build.Unlock(); target.knowledge.build.Unlock() }) }
	defer unlock()
	ctx, cancel := context.WithTimeout(ctx, testkit.RaceScale(5*time.Second))
	defer cancel()
	if err := source.handoff(ctx, request); err != nil {
		t.Fatal(err)
	}
	after, err := source.Store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	tr := after.Transfers[request.Operation]
	grain := tr.Certificate.Outputs[0].Region
	if grain == request.Region || !tr.Installed {
		t.Fatal("large region did not close in a smaller grain")
	}
	// A previously absent address in this geometric grain must already be writable
	// at R while at least one original zone remains authoritative at S.
	var fresh storage.Record
	var freshZone tree.ZoneKey
	for i := range 100000 {
		candidate := storage.Record{Collection: fmt.Sprintf("fresh-zone-%05d", i), Location: "aa", ID: "fresh"}
		z, e := tree.NewZoneKey(candidate.Collection, candidate.Location)
		if e == nil && grain.Contains(z.ID) {
			fresh, freshZone = candidate, z
			break
		}
	}
	if fresh.Collection == "" {
		t.Fatal("could not construct fresh address in grain")
	}
	if _, err := target.Store.Write("fresh", fresh); err != nil {
		t.Fatalf("fresh authority was not delegated: %v", err)
	}
	if _, err := source.Store.Write("duplicate", fresh); err == nil {
		t.Fatal("source can still write delegated empty space")
	}
	routing, _ := source.Store.CausalRouting()
	if holder, _, err := routing.HolderOfZone(freshZone); err != nil || holder != target.Self {
		t.Fatalf("fresh route: %v %v", holder, err)
	}
	// Retry of the original larger request must reuse the chosen certificate.
	beforeHash := causal.Hash(tr.Certificate)
	if err := source.handoff(ctx, request); err != nil {
		t.Fatal(err)
	}
	after, _ = source.Store.CausalState()
	if causal.Hash(after.Transfers[request.Operation].Certificate) != beforeHash {
		t.Fatal("retry changed grain")
	}
	unlock()
	cancel() // the bounded, metadata-blocked piece has finished
	finishCtx, finishCancel := context.WithTimeout(context.Background(), testkit.RaceScale(30*time.Second))
	defer finishCancel()
	if err := target.Join(finishCtx); err != nil {
		t.Fatalf("join did not acquire residual grants: %v", err)
	}
	rows, err := target.Store.CausalInventory()
	if err != nil || len(rows) != 1025 {
		t.Fatalf("completed join inventory: %d %v", len(rows), err)
	}

}

func TestHandoffWithoutSubdivisionKeepsWholeRequestedRegion(t *testing.T) {
	_, source, target := streamFixture(t, 1024)
	state, _ := source.Store.CausalState()
	request := Request{Kind: "handoff", Operation: "whole-piece", Token: state.Genesis.Token(), Target: target.Self, Region: tree.Region{}}
	if err := source.handoff(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	state, _ = source.Store.CausalState()
	if state.Transfers[request.Operation].Certificate.Outputs[0].Region != request.Region {
		t.Fatal("changed a full-piece handoff contract")
	}
}

func TestPreparedEmptyPreloadDoesNotGrantWritesOrBuildKnowledge(t *testing.T) {
	_, nodes := meshFixture(t, 2)
	source, target := nodes[0], nodes[1]
	state, _ := source.Store.CausalState()
	offer, err := source.Store.BeginCausal(context.Background(), "prepared-empty", state.Genesis.Token(), target.Self, tree.Region{})
	if err != nil {
		t.Fatal(err)
	}
	offer = wireTransfer(offer)
	target.knowledge.build.Lock()
	defer target.knowledge.build.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	out, err := target.Handle(ctx, Request{Kind: "preload", AsyncKnowledge: true, Transfer: &offer})
	if err != nil || out.hasKnowledge() || !out.AsyncKnowledge {
		t.Fatalf("prepared proof probe: %v %v", out, err)
	}
	record := storage.Record{Collection: "Demo000000000000", Location: "aa", ID: "not-installed"}
	if _, err := target.Store.Write(record.ID, record); err == nil {
		t.Fatal("preparation granted write authority")
	}
	offer.Certificate.Previous = causal.Token{Certificate: causal.Hash("unknown")}
	if _, err := target.Handle(ctx, Request{Kind: "preload", AsyncKnowledge: true, Transfer: &offer}); err == nil {
		t.Fatal("unknown token accepted")
	}
}
