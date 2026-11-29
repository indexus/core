package indexus

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// coldCluster joins the given vnodes to the first one and syncs every view.
func coldCluster(t *testing.T, ctx context.Context, firsts ...byte) *readPhaseFixture {
	t.Helper()
	var descriptors []VNodeDescriptor
	for _, first := range firsts {
		id := ID{first, 1}
		descriptors = append(descriptors, VNodeDescriptor{ID: id, Name: BASE64.Encode(id.Bytes())})
	}
	f := newReadPhaseFixture(t, descriptors, false, false)
	var hosts []string
	for _, s := range f.services {
		hosts = append(hosts, s.Self.Host)
	}
	for i := 1; i < len(f.services); i++ {
		if err := f.services[i].Join(ctx); err != nil {
			t.Fatal(err)
		}
		for _, s := range f.services[:i+1] {
			if err := s.Sync(ctx, hosts[:i+1]); err != nil {
				t.Fatal(err)
			}
		}
	}
	return f
}

func (m *coolMeter) since() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.coolSince
}

// COLD-2: a survivor that receives a fold starts a new cool window. Each cell
// was cool alone, but their sum was never observed; without a new window a
// chain of folds builds a vnode far above the rate that splits it again.
func TestCOLD2_SurvivorStartsNewCoolWindow(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := coldCluster(t, ctx, 255, 127, 63)
	for _, node := range f.nodes {
		config := CausalCompactionConfig{CoolFor: 10 * time.Millisecond, Interval: 10 * time.Millisecond, Timeout: 15 * time.Second}
		if err := node.EnableCausalCompaction(config); err != nil {
			t.Fatal(err)
		}
	}
	defer func() {
		for _, node := range f.nodes {
			node.DisableCausalCompaction()
		}
		eventually(t, "cold fold workers stopped", func() bool {
			for _, node := range f.nodes {
				if node.mesh.compactionRunning.Load() {
					return false
				}
			}
			return true
		})
	}()
	// Every meter was reset by EnableCausalCompaction before this instant, and
	// no fold can start before one measured second.
	enabled := time.Now()

	var survivor *Node
	eventually(t, "a first fold was witnessed", func() bool {
		for _, node := range f.nodes {
			_ = node.Refresh()
			_ = node.Update()
		}
		for i, node := range f.nodes {
			if !node.RetirementWitnessed() {
				continue
			}
			status, err := f.stores[i].ColdStatus()
			if err != nil {
				t.Fatal(err)
			}
			for _, candidate := range f.nodes {
				if candidate.Name() == status.Drain.Target.VNode {
					survivor = candidate
				}
			}
			return true
		}
		return false
	})
	if survivor == nil {
		t.Fatal("the witnessed fold names no known survivor")
	}
	if since := survivor.mesh.cool.since(); !since.After(enabled) {
		t.Fatalf("survivor kept its old cool window: since %v, enabled %v", since, enabled)
	}
}

// COLD-2: only the vnode that applies a write counts it as heat. An ingress
// vnode that relays every write stays cool and can still fold.
func TestCOLD2_RelayedWriteDoesNotHeatIngress(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := coldCluster(t, ctx, 255, 127)
	const count = 64
	for i := 0; i < count; i++ {
		row := storage.Record{
			Collection: "0000000000000001", Location: tree.EncodeName(tree.ID{byte(i * 4)}),
			ID: fmt.Sprintf("row-%d", i), Metrics: []float64{1},
		}
		request := mesh.Request{Kind: "write", RequestID: "heat:" + row.ID, Record: &row}
		if _, err := f.nodes[0].MeshData(ctx, request); err != nil {
			t.Fatal(err)
		}
	}
	ingress, other := f.nodes[0].mesh.writes.Load(), f.nodes[1].mesh.writes.Load()
	if other == 0 || ingress == 0 {
		t.Fatalf("the rows must spread over both cells: ingress=%d other=%d", ingress, other)
	}
	if ingress+other != count {
		t.Fatalf("each write heats exactly one vnode: ingress=%d other=%d, want %d", ingress, other, count)
	}
}
