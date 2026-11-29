package mesh

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

func TestColdCostOrientation(t *testing.T) {
	for _, tc := range []struct {
		name               string
		a, b               ColdUsage
		aDonates, bDonates bool
	}{
		{"both fit", ColdUsage{Owned: 10, Capacity: 100}, ColdUsage{Owned: 30, Capacity: 100}, true, false},
		{"only smaller disk's owner can survive", ColdUsage{Owned: 10, Capacity: 100}, ColdUsage{Owned: 30, Capacity: 60}, false, true},
		{"neither fits", ColdUsage{Owned: 10, Capacity: 60}, ColdUsage{Owned: 30, Capacity: 60}, false, false},
		{"id tie", ColdUsage{Owned: 20, Capacity: 100}, ColdUsage{Owned: 20, Capacity: 100}, false, true},
		// A fold frees a machine only by taking its last vnode: the vnode of
		// the emptier machine gives, even when it holds more.
		{"emptier machine gives", ColdUsage{Owned: 30, Capacity: 100, Machine: 2}, ColdUsage{Owned: 10, Capacity: 100, Machine: 5}, true, false},
		{"equal machines fall back to size", ColdUsage{Owned: 10, Capacity: 100, Machine: 3}, ColdUsage{Owned: 30, Capacity: 100, Machine: 3}, true, false},
		{"capacity still decides first", ColdUsage{Owned: 10, Capacity: 100, Machine: 2}, ColdUsage{Owned: 30, Capacity: 60, Machine: 5}, false, true},
		{"an older peer reports no machine", ColdUsage{Owned: 30, Capacity: 100, Machine: 2}, ColdUsage{Owned: 10, Capacity: 100}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.a.shouldDonate(tc.b, .45, false) != tc.aDonates || tc.b.shouldDonate(tc.a, .45, true) != tc.bDonates {
				t.Fatal("unexpected pair orientation")
			}
		})
	}
}

func coldNonRootPair(t *testing.T, ctx context.Context, endpoints ...string) (*network, *Service, *Service) {
	t.Helper()
	net, nodes := meshFixture(t, 4, endpoints...)
	for _, n := range nodes[1:] {
		if err := n.Join(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range nodes {
		for _, p := range nodes {
			if n != p {
				if err := n.Sync(ctx, []string{p.Self.Host}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	return net, nodes[2], nodes[3]
}

// The pair is fixed by the geometry; which side gives is the fold's one
// choice. The vnode alone on its machine gives, although it holds more: the
// fold then frees a machine instead of leaving two half-used ones.
func TestAutomaticColdEmptiesTheEmptierMachine(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_, crowded, alone := coldNonRootPair(t, ctx, "busy:1", "busy:2", "busy:3", "lone:1")
	row := storage.Record{Collection: "0000000000000001", Location: tree.EncodeName(alone.VNode.ID), ID: "row"}
	if _, _, err := alone.Store.Apply("ACK", row); err != nil {
		t.Fatal(err)
	}
	for vnode, want := range map[*Service]int{crowded: 3, alone: 1} {
		usage, err := vnode.coldUsage()
		if err != nil || usage.Machine != want {
			t.Fatalf("%s counts %d vnodes on its machine, want %d: %v", vnode.VNode.Name, usage.Machine, want, err)
		}
	}
	config := ColdConfig{Automatic: true}
	if err := crowded.Compact(ctx, config); !errors.Is(err, protocol.ErrNoBetterConfiguration) {
		t.Fatalf("the vnode of the crowded machine gave: %v", err)
	}
	if err := alone.Compact(ctx, config); err != nil {
		t.Fatal(err)
	}
	status, err := alone.Store.ColdStatus()
	if err != nil || status.Drain == nil || !status.Drain.Witnessed || status.Drain.Target != crowded.Self {
		t.Fatalf("the lone vnode did not fold into the crowded machine: %+v %v", status, err)
	}
	if _, applied, err := crowded.Store.Apply("ACK", row); err != nil || applied {
		t.Fatalf("the survivor lost the row: applied=%v error=%v", applied, err)
	}
}

func TestAutomaticColdMovesSmallerSiblingAndResumesWithoutProbe(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	net, light, heavy := coldNonRootPair(t, ctx)
	r := storage.Record{Collection: "0000000000000001", Location: tree.EncodeName(heavy.VNode.ID), ID: "heavy-row"}
	if _, _, err := heavy.Store.Apply("ACK", r); err != nil {
		t.Fatal(err)
	}
	config := ColdConfig{Automatic: true}
	if err := heavy.Compact(ctx, config); !errors.Is(err, protocol.ErrNoBetterConfiguration) {
		t.Fatalf("heavy sibling attempted to donate: %v", err)
	}
	var drop string
	net.setBefore(func(r Request) error {
		if r.Kind == drop {
			return storage.ErrClosed
		}
		return nil
	})
	drop = KindColdUsage
	if err := light.Compact(ctx, config); !errors.Is(err, storage.ErrClosed) {
		t.Fatalf("probe: %v", err)
	}
	status, err := light.Store.ColdStatus()
	if err != nil || status.Drain != nil {
		t.Fatalf("failed probe left durable work: %+v %v", status, err)
	}
	drop = KindColdPin
	if err := light.Compact(ctx, config); !errors.Is(err, storage.ErrClosed) {
		t.Fatalf("pin: %v", err)
	}
	drop = KindColdUsage
	if err := light.ResumeCold(ctx); err != nil {
		t.Fatal(err)
	}
	status, err = light.Store.ColdStatus()
	if err != nil || status.Drain == nil || !status.Drain.Witnessed || status.Drain.Target != heavy.Self {
		t.Fatalf("incomplete recovery: %+v %v", status, err)
	}
	if _, applied, err := heavy.Store.Apply("ACK", r); err != nil || applied {
		t.Fatalf("repeat write: applied=%v error=%v", applied, err)
	}
}

func TestColdCrossedProposalsReleaseAndRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_, a, b := coldNonRootPair(t, ctx)
	for _, pair := range [][2]*Service{{a, b}, {b, a}} {
		if _, err := pair[0].Store.BeginColdDrain(pair[0].VNode.Name, pair[1].Self, storage.ColdLimits{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.ResumeCold(ctx); !errors.Is(err, storage.ErrNotReady) {
		t.Fatalf("crossed pin: %v", err)
	}
	state, err := a.Store.ColdStatus()
	if err != nil || state.Pin != nil || state.Drain != nil {
		t.Fatalf("rejected source: %+v %v", state, err)
	}
	if err := b.ResumeCold(ctx); err != nil {
		t.Fatal(err)
	}
	for _, node := range []*Service{a, b} {
		state, err := node.Store.ColdStatus()
		if err != nil || state.Pin != nil || (node == b && (state.Drain == nil || !state.Drain.Witnessed)) {
			t.Fatalf("incomplete retry: %+v %v", state, err)
		}
	}
}

func TestPinnedSurvivorSkipsAutomaticDonorProbe(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	net, receiver, source := coldNonRootPair(t, ctx)
	if _, err := receiver.Store.PinColdSurvivor("incoming", source.Self, storage.ColdOffer{}); err != nil {
		t.Fatal(err)
	}
	probes := 0
	net.setBefore(func(r Request) error {
		if r.Kind == KindColdUsage {
			probes++
		}
		return nil
	})
	if err := receiver.Compact(ctx, ColdConfig{Automatic: true}); !errors.Is(err, ErrColdDeferred) {
		t.Fatalf("wanted idle tick while receiving: %v", err)
	}
	if probes != 0 {
		t.Fatalf("pinned receiver issued %d donor probes", probes)
	}
	if err := receiver.Store.ReleaseColdPin("incoming", source.Self); err != nil {
		t.Fatal(err)
	}
	err := receiver.Compact(ctx, ColdConfig{Automatic: true})
	if probes != 1 || (err != nil && !errors.Is(err, protocol.ErrNoBetterConfiguration)) {
		t.Fatalf("after release: probes=%d, err=%v", probes, err)
	}
}
