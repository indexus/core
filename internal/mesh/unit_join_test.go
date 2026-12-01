package mesh

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/metrics"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// unitJoinPair is a source holding zones and a vnode about to join it, the
// source giving units of 1 KiB so that the cell takes several.
func unitJoinPair(t *testing.T, zones int) (*network, *Service, *Service, map[string]bool) {
	t.Helper()
	net, source, target := streamFixture(t, zones)
	source.unitOnce.Do(func() {})
	source.unit = newAdaptiveUnit(1) // KiB, fixed
	expected := map[string]bool{}
	for i := range zones {
		expected[fmt.Sprintf("collection-%05d/aa/initial", i)] = true
	}
	return net, source, target, expected
}

// heldOnce checks that the two disks hold exactly the expected rows, each
// on one disk, and that no transfer is left unfinished.
func heldOnce(t *testing.T, nodes []*Service, expected map[string]bool) {
	t.Helper()
	found := map[string]int{}
	for _, node := range nodes {
		zones, err := node.Store.Inventory(false)
		if err != nil {
			t.Fatal(err)
		}
		for _, zone := range zones {
			holder, err := node.Store.ZoneHolder(zone.Zone)
			if err != nil || holder != node.Self {
				continue // rows a unit ceded, not collected yet
			}
			for _, r := range zone.Records {
				found[zone.Zone.Collection+"/"+zone.Zone.Location+"/"+r.ID]++
			}
		}
		state, err := node.Store.CausalState()
		if err != nil {
			t.Fatal(err)
		}
		for id, tr := range state.Transfers {
			if tr.Phase != causal.TransferInstalled {
				t.Fatalf("%s: transfer %s left in phase %v", node.Self.Host, id, tr.Phase)
			}
		}
	}
	for row := range expected {
		if found[row] != 1 {
			t.Fatalf("row %s is held %d times", row, found[row])
		}
	}
	if len(found) != len(expected) {
		t.Fatalf("%d rows held, %d expected", len(found), len(expected))
	}
}

// A joining vnode receives its cell unit by unit: no zone moves on its own,
// and the vnode writes its first unit before the last one is copied.
func TestJoinReceivesItsCellUnitByUnit(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	net, source, target, expected := unitJoinPair(t, 300)
	var installs, lots, copiesAfterInstall atomic.Int64
	net.setAfter(func(r Request) error {
		switch r.Kind {
		case KindUnitInstall:
			installs.Add(1)
		case KindUnitCopy:
			if installs.Load() > 0 {
				copiesAfterInstall.Add(1)
			}
		case "install-zone", "stage-zone", "mirror":
			lots.Add(1)
		}
		return nil
	})
	if err := target.Join(ctx); err != nil {
		t.Fatal(err)
	}
	if installs.Load() < 4 || copiesAfterInstall.Load() == 0 || lots.Load() != 0 {
		t.Fatalf("units installed %d, copies after the first install %d, zone lots %d", installs.Load(), copiesAfterInstall.Load(), lots.Load())
	}
	heldOnce(t, []*Service{source, target}, expected)
}

// ZONE-1 for units: while a vnode joins under writes, every acknowledged
// write is held once, by the disk that acknowledged it or its successor.
func TestJoinByUnitsKeepsEveryWriteAcknowledgedMeanwhile(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, source, target, expected := unitJoinPair(t, 200)
	source.unit = newAdaptiveUnit(16) // the zones grow while they are written
	var mu sync.Mutex
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for w := range 4 {
		wg.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				zone := (w*53 + i*17) % 200
				row := storage.Record{Collection: fmt.Sprintf("collection-%05d", zone), Location: "aa", ID: fmt.Sprintf("live-%d-%d", w, i)}
				for ctx.Err() == nil {
					_, err := source.Handle(ctx, Request{Kind: "write", RequestID: row.ID, Record: &row})
					if err == nil {
						mu.Lock()
						expected[row.Collection+"/aa/"+row.ID] = true
						mu.Unlock()
						time.Sleep(time.Millisecond)
						break
					}
					if !errors.Is(err, storage.ErrFrozen) && !errors.Is(err, storage.ErrNotReady) && !errors.Is(err, storage.ErrNotOwner) {
						t.Errorf("write %s: %v", row.ID, err)
						return
					}
					time.Sleep(time.Millisecond)
				}
			}
		})
	}
	err := target.Join(ctx)
	close(stop)
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}
	if len(expected) < 300 {
		t.Fatalf("only %d writes landed during the join", len(expected)-200)
	}
	heldOnce(t, []*Service{source, target}, expected)
}

// A frozen unit has no writer: its source refuses, and the joining vnode
// does not write it before its install.
func TestAFrozenUnitOfAJoinHasNoWriter(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	net, source, target, expected := unitJoinPair(t, 120)
	var probed atomic.Bool
	net.setBefore(func(r Request) error {
		if r.Kind != KindUnitInstall || !probed.CompareAndSwap(false, true) {
			return nil
		}
		zones, err := source.Store.UnitZones(ctx, r.Cession.Region)
		if err != nil || len(zones) == 0 {
			return fmt.Errorf("the unit names no zone: %v", err)
		}
		row := storage.Record{Collection: zones[0].Collection, Location: zones[0].Location, ID: "refused"}
		if _, _, err = source.Store.Apply("refused-at-source", row); !errors.Is(err, storage.ErrFrozen) {
			return fmt.Errorf("the source wrote a frozen unit: %v", err)
		}
		if _, _, err = target.Store.Apply("refused-at-target", row); !errors.Is(err, storage.ErrNotOwner) {
			return fmt.Errorf("the target wrote a unit it has not installed: %v", err)
		}
		return nil
	})
	if err := target.Join(ctx); err != nil {
		t.Fatal(err)
	}
	if !probed.Load() {
		t.Fatal("no unit install was observed")
	}
	heldOnce(t, []*Service{source, target}, expected)
}

// A join cut at any request of a unit ends when it is asked again: the unit
// resumes from its durable phase, and nothing is lost or held twice.
func TestJoinResumesAUnitFromEveryCut(t *testing.T) {
	t.Parallel()
	for _, cut := range []string{"before:admit", "after:preload", "before:unit-copy", "after:unit-copy", "before:unit-install", "after:unit-install"} {
		t.Run(cut, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			net, source, target, expected := unitJoinPair(t, 160)
			var seen atomic.Int64
			var dropped atomic.Bool
			inject := func(phase string) func(Request) error {
				return func(r Request) error {
					// The third request of the kind: units are in every phase.
					if cut == phase+":"+r.Kind && seen.Add(1) == 3 {
						dropped.Store(true)
						return errors.Join(storage.ErrClosed, errors.New("injected cut"))
					}
					return nil
				}
			}
			net.setBefore(inject("before"))
			net.setAfter(inject("after"))
			first := target.Join(ctx)
			if !dropped.Load() {
				t.Fatalf("cut not exercised: %v", first)
			}
			net.setBefore(nil)
			net.setAfter(nil)
			if err := target.Join(ctx); err != nil {
				t.Fatal(err)
			}
			// A source whose install was answered into the void completes
			// the unit at its next resume.
			if err := source.Resume(ctx); err != nil {
				t.Fatal(err)
			}
			heldOnce(t, []*Service{source, target}, expected)
		})
	}
}

// A zone written or born while its unit is copied is sent again after the
// freeze: the joining vnode installs what the source held when it froze.
func TestJoinByUnitsCarriesWritesMadeDuringTheCopy(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	net, source, target, expected := unitJoinPair(t, 120)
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
		zone := r.Transfer.Snapshots[0].Zone
		for _, row := range []storage.Record{
			{Collection: zone.Collection, Location: zone.Location, ID: fmt.Sprint("late", written)},
			{Collection: zone.Collection, Location: zone.Location + "0", ID: fmt.Sprint("born", written)},
		} {
			_, applied, err := source.Store.Apply("late:"+row.Location+row.ID, row)
			if err == nil && applied {
				expected[row.Collection+"/"+row.Location+"/"+row.ID] = true
				written++
			} else if err != nil && !errors.Is(err, storage.ErrNotOwner) && !errors.Is(err, storage.ErrFrozen) {
				return err
			}
		}
		return nil
	})
	if err := target.Join(ctx); err != nil {
		t.Fatal(err)
	}
	if written < 2 {
		t.Fatalf("%d writes landed during the copies", written)
	}
	heldOnce(t, []*Service{source, target}, expected)
	// The joined vnode owns its whole cell.
	m, err := target.Membership()
	if err != nil {
		t.Fatal(err)
	}
	cell, err := tree.Cell(m.Current(), target.VNode.Name)
	if err != nil {
		t.Fatal(err)
	}
	rights, err := target.Store.Rights(cell)
	if err != nil {
		t.Fatal(err)
	}
	var regions []tree.Region
	for _, r := range rights {
		regions = append(regions, r.Region)
	}
	if !tree.CoversRegions(cell, regions) {
		t.Fatal("the joined vnode does not hold its cell")
	}
}

// A join is not paced on a busy host: its copies are what takes the writes
// of that host away. Not parallel: it reads a counter of the process.
func TestJoinByUnitsIsNotPacedOnABusyHost(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, source, target, expected := unitJoinPair(t, 120)
	source.SetCopyBudget(hostBudgets(t, 1, 1)[0])
	source.ObserveCopyPressure(95, 50, true)
	paced := metrics.Handoffs.CopyPacedLots.Load()
	if err := target.Join(ctx); err != nil {
		t.Fatal(err)
	}
	if got := metrics.Handoffs.CopyPacedLots.Load() - paced; got != 0 {
		t.Fatalf("%d copies of the join yielded to the host", got)
	}
	heldOnce(t, []*Service{source, target}, expected)
}

// A zone written during the copy of its unit is sent again before the
// freeze: the frozen unit then has nothing left to send (pre-copy).
func TestAUnitCatchesUpBeforeItFreezes(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	net, source, target, expected := unitJoinPair(t, 160)
	var mu sync.Mutex
	written := map[causal.TransferID]bool{}
	var caught, frozen atomic.Int64
	net.setBefore(func(r Request) error {
		if r.Kind != KindUnitCopy || r.Transfer == nil || len(r.Transfer.Snapshots) == 0 {
			return nil
		}
		routing, err := source.Store.CausalRouting()
		if err != nil {
			return err
		}
		if phase, _ := routing.TransferPhase(r.Operation); phase >= causal.TransferSealed {
			frozen.Add(1)
		} else if !r.UnitReset {
			caught.Add(1)
		}
		return nil
	})
	net.setAfter(func(r Request) error {
		if r.Kind != KindUnitCopy || !r.UnitReset || r.Transfer == nil || len(r.Transfer.Snapshots) == 0 {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		if written[r.Operation] {
			return nil
		}
		written[r.Operation] = true
		zone := r.Transfer.Snapshots[0].Zone
		row := storage.Record{Collection: zone.Collection, Location: zone.Location, ID: "during-" + r.Operation.String()}
		if _, applied, err := source.Store.Apply("during:"+r.Operation.String(), row); err != nil {
			return err
		} else if applied {
			expected[row.Collection+"/"+row.Location+"/"+row.ID] = true
		}
		return nil
	})
	if err := target.Join(ctx); err != nil {
		t.Fatal(err)
	}
	if caught.Load() == 0 || frozen.Load() != 0 {
		t.Fatalf("copies sent again before the freeze %d, under it %d", caught.Load(), frozen.Load())
	}
	heldOnce(t, []*Service{source, target}, expected)
}
