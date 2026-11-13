package indexus

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/mesh"
)

type blockingPrefixTransport struct {
	mesh.Transport
	active, max atomic.Int64
	started     chan struct{}
}

func (p *blockingPrefixTransport) Exchange(ctx context.Context, host string, request mesh.Request) (mesh.Response, error) {
	if request.Kind != mesh.KindInventoryPrefix && request.Kind != "inventory" {
		return p.Transport.Exchange(ctx, host, request)
	}
	active := p.active.Add(1)
	defer p.active.Add(-1)
	for {
		max := p.max.Load()
		if active <= max || p.max.CompareAndSwap(max, active) {
			break
		}
	}
	p.started <- struct{}{}
	<-ctx.Done()
	return mesh.Response{}, ctx.Err()
}
func TestReadContextsShareNodeBudgetAndCancelQueuedWork(t *testing.T) {
	descriptors := []VNodeDescriptor{{ID: ID{16}}, {ID: ID{144}}}
	for i := range descriptors {
		descriptors[i].Name = EncodeName(descriptors[i].ID)
	}
	f := newReadPhaseFixture(t, descriptors, false, false)
	ingress := f.nodes[1]
	blocked := &blockingPrefixTransport{Transport: f.net, started: make(chan struct{}, 256)}
	f.services[1].Peers = blocked
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const callers = 256
	entered := make(chan struct{}, callers)
	failures := make(chan error, callers)
	var wait sync.WaitGroup
	for i := 0; i < callers; i++ {
		i := i
		wait.Add(1)
		go func() {
			defer wait.Done()
			entered <- struct{}{}
			var err error
			if i%2 == 0 {
				_, err = ingress.GetRecordsContext(ctx, "Collection000000", "aa", 100)
			} else {
				_, _, err = ingress.GetSetContext(ctx, "Collection000000", "aa", true, nil, true)
			}
			failures <- err
		}()
	}
	for range callers {
		<-entered
	}
	for range batchParallelism {
		select {
		case <-blocked.started:
		case <-time.After(3 * time.Second):
			t.Fatal("read workers did not start")
		}
	}
	select {
	case <-blocked.started:
		t.Fatal("more than node-wide read budget active")
	case <-time.After(20 * time.Millisecond):
	}
	cancel()
	wait.Wait()
	close(failures)
	for err := range failures {
		if !errors.Is(err, context.Canceled) {
			t.Errorf("queued/read cancellation: %v", err)
		}
	}
	if blocked.max.Load() != batchParallelism || blocked.active.Load() != 0 || len(ingress.mesh.readSlots) != 0 {
		t.Fatalf("read budget leaked: max=%d active=%d slots=%d", blocked.max.Load(), blocked.active.Load(), len(ingress.mesh.readSlots))
	}
}
func TestGetSetsReturnsNoBodyWhenAnyReadFails(t *testing.T) {
	node := newNodeOn(t, 64)
	for _, envelope := range []bool{false, true} {
		t.Run(fmt.Sprint(envelope), func(t *testing.T) {
			body, err := node.GetSets("Demo000000000000", []string{"aa", "!"}, 32, []func(*Abelian) int{func(a *Abelian) int { return a.Count() }}, true, nil, true, envelope)
			if err == nil || body != nil {
				t.Fatalf("failed member presented partial success: body=%d err=%v", len(body), err)
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if body, err := node.GetSetsContext(ctx, "Demo000000000000", []string{"aa"}, 32, nil, true, nil, true, false); !errors.Is(err, context.Canceled) || body != nil {
		t.Fatalf("cancelled batch: body=%d err=%v", len(body), err)
	}
}

func TestReadContextCanCancelWhileColdSummaryRefreshIsBusy(t *testing.T) {
	node := newNodeOn(t, 64)
	node.mesh.refreshMu.Lock()
	defer node.mesh.refreshMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		_, _, err := node.GetSetContext(ctx, "Demo000000000000", "aa", true, nil, false)
		finished <- err
	}()
	select {
	case err := <-finished:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("cold refresh cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("read remained blocked behind refresh after cancellation")
	}
}

type cancelFoldContext struct {
	context.Context
	cancel context.CancelFunc
	calls  atomic.Int32
	at     int32
}

func (c *cancelFoldContext) Err() error {
	at := c.at
	if at == 0 {
		at = 2
	}
	if c.calls.Add(1) == at {
		c.cancel()
	}
	return c.Context.Err()
}
func TestCancelledRebuildKeepsVisibleSummary(t *testing.T) {
	n := newNodeOn(t, 64)
	if err := n.New(&Item{Collection: "Demo000000000000", Location: "aaa", Id: "row", Metrics: []float64{1}}, "@", nil); err != nil {
		t.Fatal(err)
	}
	if !n.meshEnsureSummary() {
		t.Fatal("not ready")
	}
	old := n.mesh.summaries
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := n.meshFoldLocalInventoryContext(ctx, n.mesh.currentView()); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if n.mesh.summaries != old || n.summaryOwned("Demo000000000000", "@").Count() != 1 {
		t.Fatal("cancelled rebuild replaced live cache")
	}
}

func TestReadBatchRejectsOversizeAndDeduplicates(t *testing.T) {
	n := newNodeOn(t, 64)
	if body, err := n.GetSets("Demo000000000000", make([]string, MaxReadLocations+1), 32, nil, false, nil, false, false); err == nil || body != nil {
		t.Fatalf("unbounded batch: %v", err)
	}
	one, err := n.GetSets("Demo000000000000", []string{"a"}, 32, nil, false, nil, false, false)
	if err != nil {
		t.Fatal(err)
	}
	repeated, err := n.GetSets("Demo000000000000", []string{"a", " a ", "", "a"}, 32, nil, false, nil, false, false)
	if err != nil || string(repeated) != string(one) {
		t.Fatalf("duplicate work/result: %v", err)
	}
}
