package mesh

import (
	"context"
	"errors"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/storage"
)

// PreFill250k is the mesh state observed on the 250k pessimistic 96-bit run
// immediately before the generator queue ran away (samples.csv scope=mesh,
// calm window t≈285–290 s, then the long spawn 8040→9040).
//
// Reproduce the two halves of the logical deadlock:
//
//		go test ./internal/mesh -run 'TestDivergentMirrorKeepsSourceWritable|TestLogicalDeadlock_' -count=1 -v
//
//	 1. TestDivergentMirrorKeepsSourceWritable — warm Join returns ErrRhoDiverged
//	    under growing write backlog; donor stays writable; Join succeeds once
//	    load drops (escape hatch of the 250k run after offered=0).
//	 2. TestLogicalDeadlock_FrozenDonateKeepsFenceAcrossFailedInstall — after
//	    PrepareCausal, donate is ErrFrozen, keep on the same disk stays live,
//	    a failed post-freeze step leaves the fence armed.
//
// Full bench recipe (same shape, slower):
//
//	go run ./cmd/benchmark -profiles pessimistic -volumes 40000 \
//	  -rates 300,600,900 -summaries -machines 0 -latency-ms 50 \
//	  -machine-slots 2 -machine-service-ms 2 -items-per-vnode 10000 \
//	  -max-vnodes-per-machine 5 -max-machines 0 -workers 256 \
//	  -queue 32767 -storage durable-batch -out .local/benchmarks/handoff-stall-repro
type PreFill250k struct {
	ElapsedSeconds   float64
	VNodes           int
	Machines         int
	Queue            int
	PendingTransfers int
	OfferedRPS       float64
	ACKRPS           float64
	DonorHost        string
	DonorRows        int
	TargetHost       string
	TargetRows       int
	DonateRows       int
	KeepRows         int
	MaxRowShare      float64
	FlushMaxMS       float64
}

// ObservedPreFill250k is the last calm sample before the open-loop queue
// climbs for good (progress t≈290: queue=58, moving=1, then spawn #15 starts
// at t=295.2 with JoinSeconds=361.8 and only finishes after offered=0).
var ObservedPreFill250k = PreFill250k{
	ElapsedSeconds:   290.1,
	VNodes:           15,
	Machines:         8,
	Queue:            58,
	PendingTransfers: 1,
	OfferedRPS:       594,
	ACKRPS:           550,
	DonorHost:        "http://m0-v1:1",
	DonorRows:        11437,
	TargetHost:       "http://m7-v15:1", // appears ~t=293 with 0 live rows
	TargetRows:       0,
	DonateRows:       7601,
	KeepRows:         3642,
	MaxRowShare:      0.101,
	FlushMaxMS:       2674,
}

func TestObservedPreFill250kIsInternallyConsistent(t *testing.T) {
	s := ObservedPreFill250k
	if s.VNodes != 15 || s.Machines != 8 || s.Queue > 100 {
		t.Fatalf("pre-fill snapshot drifted: %+v", s)
	}
	if s.DonateRows+s.KeepRows > s.DonorRows+500 {
		// DonorRows is the observation at spawn decision; donate+keep come from
		// the split plan and may slightly disagree with the live count.
		t.Fatalf("donate(%d)+keep(%d) vs donor rows %d", s.DonateRows, s.KeepRows, s.DonorRows)
	}
	if s.TargetRows != 0 {
		t.Fatal("target must start with zero live rows during the stall")
	}
}

// TestLogicalDeadlock_FrozenDonateKeepsFenceAcrossFailedInstall shows the
// second half of the 250k stall: PrepareCausal freezes only the donate
// region; keep stays writable on the same donor disk; a failed install leaves
// the fence armed (ErrFrozen) until a later successful completion — the
// open-loop generator queues donate writes for the whole stuck window.
func TestLogicalDeadlock_FrozenDonateKeepsFenceAcrossFailedInstall(t *testing.T) {
	net, nodes := meshFixture(t, 2)
	source, target := nodes[0], nodes[1]
	ctx := context.Background()

	donate := storage.Record{Collection: "donate", Location: "aa", ID: "d0", Metrics: []float64{1}}
	keep := storage.Record{Collection: "keep", Location: "zz", ID: "k0", Metrics: []float64{1}}
	donateZone, err := protocol.NewZoneKey(donate.Collection, donate.Location)
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range []storage.Record{donate, keep} {
		if _, err := source.Handle(ctx, Request{Kind: "write", RequestID: "seed-" + record.ID, Record: &record}); err != nil {
			t.Fatal(err)
		}
	}

	state, err := source.Store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Installed) == 0 {
		t.Fatal("missing genesis grant")
	}
	token := state.Installed[0]
	// Freeze exactly the donate zone — same shape as a HOT split's donate half
	// on one donor disk while keep remains independently live.
	var full protocol.ID
	for i := range full {
		full[i] = 0xff
	}
	region := causal.Region{Mask: full, Value: donateZone.ID}
	offer, err := source.Store.PrepareCausal("stall-op", token, target.Self, region)
	if err != nil {
		t.Fatal(err)
	}
	if !offer.Frozen {
		t.Fatal("PrepareCausal did not freeze")
	}

	if _, err := source.Handle(ctx, Request{
		Kind: "write", RequestID: "donate-frozen",
		Record: &storage.Record{Collection: donate.Collection, Location: donate.Location, ID: "during", Metrics: []float64{2}},
	}); !errors.Is(err, storage.ErrFrozen) {
		t.Fatalf("donate write: %v want ErrFrozen", err)
	}
	if _, err := source.Handle(ctx, Request{
		Kind: "write", RequestID: "keep-live",
		Record: &storage.Record{Collection: keep.Collection, Location: keep.Location, ID: "during", Metrics: []float64{2}},
	}); err != nil {
		t.Fatalf("keep write during donate freeze: %v", err)
	}

	// A failed post-freeze step must leave the fence armed (no implicit thaw).
	net.before = func(request Request) error {
		if request.Kind == "stage" || request.Kind == "install" || request.Kind == "stage-zone" || request.Kind == "install-zone" {
			return storage.ErrNotReady
		}
		return nil
	}
	if err := source.handoff(ctx, Request{
		Kind: "handoff", Operation: "stall-op", Token: token, Region: region,
		Target: target.Self, TargetVNode: target.VNode, Host: target.Self.Host,
	}); err == nil {
		t.Fatal("expected handoff to fail after freeze")
	}
	if _, _, err := source.Store.Apply(0, "donate-still-frozen", storage.Record{Collection: donate.Collection, Location: donate.Location, ID: "still", Metrics: []float64{3}}); !errors.Is(err, storage.ErrFrozen) && !errors.Is(err, storage.ErrNotOwner) {
		t.Fatalf("fence cleared on failed handoff: %v", err)
	}

	net.before = nil
	// Completing the frozen transfer (or a later Resume/Join) is what unblocks
	// donate writers — matching the 250k escape only after offered fell to 0.
	if err := source.handoff(ctx, Request{
		Kind: "handoff", Operation: "stall-op", Token: token, Region: region,
		Target: target.Self, TargetVNode: target.VNode, Host: target.Self.Host,
	}); err != nil {
		t.Fatalf("handoff complete after fault cleared: %v", err)
	}
}
