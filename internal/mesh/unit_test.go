package mesh

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/storage"
)

// unitPair is a root and a joined vnode holding rows in many zones, with
// units of 1 KiB: the fold of nodes[1] into nodes[0] takes many of them.
func unitPair(t *testing.T, ctx context.Context, zones int) (*network, []*Service, func(), map[string]storage.Record) {
	t.Helper()
	net, nodes, reopen := coldRestartFixture(t)
	expected := map[string]storage.Record{}
	for i := range zones {
		row := storage.Record{Collection: "0000000000000001", Location: fmt.Sprintf("%04d", i), ID: fmt.Sprint("row", i), Metrics: []float64{float64(i)}}
		if _, err := nodes[0].Write(ctx, "seed:"+row.ID, row); err != nil {
			t.Fatal(err)
		}
		expected[row.Location+":"+row.ID] = row
	}
	if err := nodes[1].Join(ctx); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		for i, node := range nodes {
			if err := node.Sync(ctx, []string{nodes[1-i].Self.Host}); err != nil {
				t.Fatal(err)
			}
			if err := node.Resume(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, node := range nodes {
		node.unitOnce.Do(func() {})
		node.unit = newAdaptiveUnit(1) // KiB, fixed
	}
	return net, nodes, reopen, expected
}

// countKind counts the requests of one kind that were answered.
func countKind(net *network, kind string) *atomic.Int64 {
	var n atomic.Int64
	net.setAfter(func(r Request) error {
		if r.Kind == kind {
			n.Add(1)
		}
		return nil
	})
	return &n
}

// foldedRights checks a finished fold: the source retired and empty of
// rights and transfers, the survivor unpinned, its rights merged into one.
func foldedRights(t *testing.T, ctx context.Context, nodes []*Service) {
	t.Helper()
	status, err := nodes[1].Store.ColdStatus()
	if err != nil || status.Drain == nil || !status.Drain.Witnessed {
		t.Fatalf("retirement not witnessed: %+v %v", status, err)
	}
	if pin, err := nodes[0].Store.ColdStatus(); err != nil || pin.Pin != nil {
		t.Fatalf("survivor still pinned: %+v %v", pin, err)
	}
	if err = nodes[1].Resume(ctx); err != nil {
		t.Fatal(err)
	}
	source, err := nodes[1].Store.CausalState()
	if err != nil || len(source.Permissions.Native) != 0 || len(source.Transfers) != 0 {
		t.Fatalf("the source keeps %d rights and %d transfers (%v)", len(source.Permissions.Native), len(source.Transfers), err)
	}
	if err = nodes[0].Resume(ctx); err != nil {
		t.Fatal(err)
	}
	survivor, err := nodes[0].Store.CausalState()
	if err != nil || len(survivor.Permissions.Native) != 1 || len(survivor.Transfers) != 0 {
		t.Fatalf("the survivor holds %d rights and %d transfers, want the one right of the whole space (%v)", len(survivor.Permissions.Native), len(survivor.Transfers), err)
	}
}

// folded checks a finished fold, and that every row and every seed receipt
// is at the survivor.
func folded(t *testing.T, ctx context.Context, nodes []*Service, expected map[string]storage.Record) {
	t.Helper()
	foldedRights(t, ctx, nodes)
	assertColdRows(t, ctx, nodes, expected, false)
	for _, r := range expected {
		if _, applied, err := nodes[0].Store.Apply("seed:"+r.ID, r); err != nil || applied {
			t.Fatalf("receipt of %s lost: applied=%t %v", r.ID, applied, err)
		}
	}
}

// A fold moves a right in several units, each installed in one request, and
// the survivor ends with one right again.
func TestColdFoldMovesARightUnitByUnit(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	net, nodes, _, expected := unitPair(t, ctx, 240)
	installs := countKind(net, KindUnitInstall)
	if err := nodes[1].Compact(ctx, ColdConfig{}); err != nil {
		t.Fatal(err)
	}
	if installs.Load() < 8 {
		t.Fatalf("%d units for about 120 zones of 1 KiB units, want many", installs.Load())
	}
	folded(t, ctx, nodes, expected)
	for _, node := range nodes {
		node.units.mu.Lock()
		if node.units.total != 0 || len(node.units.units) != 0 {
			t.Errorf("%s keeps a spool of %d bytes after the fold", node.VNode.Name, node.units.total)
		}
		node.units.mu.Unlock()
	}
}

// Both disks are reopened after a cut in the middle of the fold: a unit is
// then copied, frozen or issued, and the next one already copied ahead.
func TestColdFoldResumesAUnitFromEveryCut(t *testing.T) {
	t.Parallel()
	for _, cut := range []string{"before:admit", "after:preload", "before:unit-copy", "after:unit-copy", "before:unit-install", "after:unit-install"} {
		t.Run(cut, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			net, nodes, reopen, expected := unitPair(t, ctx, 160)
			var seen atomic.Int64
			var dropped atomic.Bool
			inject := func(phase string) func(Request) error {
				return func(r Request) error {
					// The fourth request of the kind: units are in every phase.
					if cut == phase+":"+r.Kind && seen.Add(1) == 4 {
						dropped.Store(true)
						return errors.Join(storage.ErrClosed, errors.New("injected cut"))
					}
					return nil
				}
			}
			net.setBefore(inject("before"))
			net.setAfter(inject("after"))
			if err := nodes[1].Compact(ctx, ColdConfig{}); err == nil || !dropped.Load() {
				t.Fatalf("cut not exercised: dropped=%t err=%v", dropped.Load(), err)
			}
			net.setBefore(nil)
			net.setAfter(nil)
			assertColdRows(t, ctx, nodes, expected, true)
			reopen()
			if err := nodes[1].Resume(ctx); err != nil {
				t.Fatal(err)
			}
			folded(t, ctx, nodes, expected)
		})
	}
}

// A write and a zone born while a unit is copied reach the survivor: the
// seal sends again what the freeze found changed.
func TestColdFoldCarriesWritesMadeDuringTheCopy(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	net, nodes, _, expected := unitPair(t, ctx, 120)
	var mu sync.Mutex
	written := 0
	net.setAfter(func(r Request) error {
		if r.Kind != KindUnitCopy || r.Transfer == nil || len(r.Transfer.Snapshots) == 0 {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		if written >= 6 {
			return nil
		}
		// The zone just copied takes a second record, and a zone is born
		// beside it; either may fall outside the source's cell.
		zone := r.Transfer.Snapshots[0].Zone
		for _, row := range []storage.Record{
			{Collection: zone.Collection, Location: zone.Location, ID: fmt.Sprint("late", written)},
			{Collection: zone.Collection, Location: zone.Location + "0", ID: fmt.Sprint("born", written)},
		} {
			_, applied, err := nodes[1].Store.Apply("late:"+row.Location+row.ID, row)
			if err == nil && applied {
				expected[row.Location+":"+row.ID] = row
				written++
			} else if err != nil && !errors.Is(err, storage.ErrNotOwner) && !errors.Is(err, storage.ErrFrozen) {
				return err
			}
		}
		return nil
	})
	if err := nodes[1].Compact(ctx, ColdConfig{}); err != nil {
		t.Fatal(err)
	}
	net.setAfter(nil)
	if written < 2 {
		t.Fatalf("%d writes landed during the copies", written)
	}
	status, err := nodes[1].Store.ColdStatus()
	if err != nil || status.Drain == nil || !status.Drain.Witnessed {
		t.Fatalf("retirement not witnessed: %+v %v", status, err)
	}
	assertColdRows(t, ctx, nodes, expected, false)
}

// A survivor that lost what it received refuses the install, and the source
// sends the frozen unit again.
func TestColdFoldSendsAUnitAgainToASurvivorThatLostIt(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	net, nodes, _, expected := unitPair(t, ctx, 120)
	var lost, resets atomic.Int64
	net.setBefore(func(r Request) error {
		switch {
		case r.Kind == KindUnitInstall && lost.Add(1) == 2:
			nodes[0].units.drop(r.Cession.ID)
		case r.Kind == KindUnitCopy && r.UnitReset && lost.Load() >= 2:
			resets.Add(1)
		}
		return nil
	})
	if err := nodes[1].Compact(ctx, ColdConfig{}); err != nil {
		t.Fatal(err)
	}
	net.setBefore(nil)
	if resets.Load() == 0 {
		t.Fatal("the unit was not sent again")
	}
	folded(t, ctx, nodes, expected)
}

// Heat calls a fold off between two units. What moved stays at the survivor,
// the rest stays at the source, both unsealed, and every row is served. A
// later fold moves the rest.
func TestColdFoldStopsBetweenTwoUnitsWhenHeated(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	net, nodes, _, expected := unitPair(t, ctx, 200)
	var installs atomic.Int64
	net.setAfter(func(r Request) error {
		if r.Kind != KindUnitInstall || installs.Add(1) != 3 {
			return nil
		}
		// The source takes writes beyond its budget, wherever it still may.
		heated := 0
		for i := 0; heated < 3 && i < 200; i++ {
			row := storage.Record{Collection: "0000000000000001", Location: fmt.Sprintf("%04d", i), ID: "hot"}
			if _, applied, err := nodes[1].Store.Apply("hot:"+row.Location, row); err == nil && applied {
				expected[row.Location+":"+row.ID] = row
				heated++
			}
		}
		if heated < 3 {
			return fmt.Errorf("the source took %d writes", heated)
		}
		return nil
	})
	if err := nodes[1].Compact(ctx, ColdConfig{HeatBudget: 1}); !errors.Is(err, protocol.ErrColdPlanPreempted) {
		t.Fatalf("a heated fold: %v", err)
	}
	net.setAfter(nil)
	moved := installs.Load()
	state, err := nodes[1].Store.CausalState()
	if err != nil || len(state.Permissions.Native) == 0 || len(state.Transfers) != 0 {
		t.Fatalf("after %d units the source holds %d rights and %d transfers (%v)", moved, len(state.Permissions.Native), len(state.Transfers), err)
	}
	for i, node := range nodes {
		if status, err := node.Store.ColdStatus(); err != nil || status.Drain != nil || status.Pin != nil {
			t.Fatalf("node %d still sealed: %+v %v", i, status, err)
		}
	}
	assertColdRows(t, ctx, nodes, expected, false)

	// The rest continues the walk the first fold began: the survivor ends
	// with one right, as after a fold in one go.
	if err := nodes[1].Compact(ctx, ColdConfig{}); err != nil {
		t.Fatalf("the fold of the rest: %v", err)
	}
	for _, r := range expected {
		if r.ID == "hot" {
			delete(expected, r.Location+":"+r.ID) // written by the source: no seed receipt to replay
			if _, applied, err := nodes[0].Store.Apply("hot:"+r.Location, r); err != nil || applied {
				t.Fatalf("receipt of a write made between the folds lost: applied=%t %v", applied, err)
			}
			expected[r.Location+":"+r.ID] = r
		}
	}
	foldedRights(t, ctx, nodes)
	assertColdRows(t, ctx, nodes, expected, false)
}

// A pass of the fold that reaches its deadline stops carving and leaves no
// unit frozen: the units it had copied are cut over all the same. The next
// pass moves the rest.
func TestColdFoldPassDeadlineLeavesNoUnitFrozen(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	net, nodes, _, expected := unitPair(t, ctx, 200)
	pass, deadline := context.WithCancel(ctx)
	defer deadline()
	var copies atomic.Int64
	net.setAfter(func(r Request) error {
		if r.Kind == KindUnitCopy && copies.Add(1) == 5 {
			deadline()
		}
		return nil
	})
	if err := nodes[1].Compact(pass, ColdConfig{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("a pass past its deadline: %v", err)
	}
	net.setAfter(nil)
	frozen, err := nodes[1].Store.FrozenOutgoing()
	if err != nil || len(frozen) != 0 {
		t.Fatalf("the pass left %d units frozen (%v)", len(frozen), err)
	}
	state, err := nodes[1].Store.CausalState()
	if err != nil || len(state.Permissions.Native) == 0 {
		t.Fatalf("the pass moved everything, the deadline came too late: %d rights (%v)", len(state.Permissions.Native), err)
	}
	assertColdRows(t, ctx, nodes, expected, false)
	if err := nodes[1].Resume(ctx); err != nil {
		t.Fatal(err)
	}
	folded(t, ctx, nodes, expected)
}
