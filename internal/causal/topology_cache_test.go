package causal

import (
	"encoding/binary"
	"fmt"
	"sort"
	"sync"
	"testing"

	"github.com/indexus/go-indexus-core/internal/protocol"
)

func TestCachedCurrentPublishesOnlyValidatedReadyMembership(t *testing.T) {
	root, g, j, k := fixture(t)
	r := replica(t, root, g)
	first := r.view
	merge(t, r, k) // dependent activation remains pending; no membership publication.
	if r.view != first || r.Current().Len() != 1 {
		t.Fatal("pending activation changed cached membership")
	}
	merge(t, r, j)
	if r.view == first || r.Current().Len() != 3 {
		t.Fatal("ready activation did not publish membership")
	}
	before := r.view
	bad := j.Activations[0]
	bad.Holder.Storage = "forged"
	if err := r.Merge(TopologyDelta{Activations: []ActivationRecord{bad}}); err == nil {
		t.Fatal("invalid activation accepted")
	}
	if r.view != before || r.Current().Len() != 3 {
		t.Fatal("invalid merge changed cache")
	}
	merge(t, r, j)
	if r.view != before {
		t.Fatal("duplicate merge rebuilt unchanged view")
	}
	copy := r.Current()
	copy.Remove(root.Name)
	copy.Active[0].Name = "mutated"
	copy.ReserveRetired(root.ID)
	if !r.Current().HasName(root.Name) || r.Current().IsRetiredID(root.ID) || r.Digest() != Digest(before.Digest) {
		t.Fatal("Current leaked mutable view")
	}
	for _, d := range r.Current().Active {
		h, err := r.Route(d.ID)
		if err != nil || h.VNode != d.Name {
			t.Fatalf("route %s: %+v %v", d.Name, h, err)
		}
	}
}

func TestCachedCurrentMOVEKeepsMembershipButChangesPhysicalRoute(t *testing.T) {
	root, g, _, _ := fixture(t)
	r := replica(t, root, g)
	before := r.view
	target := Holder{VNode: root.Name, Host: "replacement-host", Storage: "replacement-disk"}
	certificate := Certificate{Cluster: g.Cluster, Operation: "move-root", Previous: g.Token(), From: g.Holder, Outputs: []Grant{{Region: Region{}, Holder: target}}}
	move := PlacementRecord{VNode: root.Name, Operation: "move-root", Previous: placementOrigin(g.Holder), From: g.Holder, To: target, Proof: []Token{{certificate.Digest(), 0}}}
	merge(t, r, TopologyDelta{Certificates: []Certificate{certificate}, Placements: []PlacementRecord{move}})
	if r.view != before || r.Digest() != Digest(before.Digest) {
		t.Fatal("MOVE rebuilt logical membership")
	}
	if got, err := r.Route(root.ID); err != nil || got != target {
		t.Fatalf("stale physical placement: %+v %v", got, err)
	}
	invalid := move
	invalid.Operation = "fork-move"
	invalid.To.Storage = "other-disk"
	if err := r.Merge(TopologyDelta{Placements: []PlacementRecord{invalid}}); err == nil {
		t.Fatal("conflicting MOVE accepted")
	}
	if got, err := r.Route(root.ID); err != nil || got != target || r.view != before {
		t.Fatal("invalid MOVE changed route/cache")
	}
}

func TestCachedCurrentRetirementInvalidatesAndRetainsNamespace(t *testing.T) {
	root, g, j, _ := fixture(t)
	r := replica(t, root, g)
	merge(t, r, j)
	before := r.view
	activation, parent := j.Activations[0], j.Certificates[0]
	back := Certificate{Cluster: g.Cluster, Operation: "retire-j", Previous: Token{parent.Digest(), 0}, From: activation.Holder, Outputs: []Grant{{parent.Outputs[0].Region, g.Holder}}}
	retirement := RetirementRecord{VNode: activation.VNode, From: activation.Holder, Op: Dot{activation.Holder.Storage, 2}, Dependencies: Frontier{activation.Holder.Storage: 1}, Proof: []Token{{back.Digest(), 0}}}
	merge(t, r, TopologyDelta{Certificates: []Certificate{back}, Retirements: []RetirementRecord{retirement}})
	if r.view == before || r.Current().HasName(activation.VNode.Name) || !r.Current().IsRetiredID(activation.VNode.ID) {
		t.Fatal("retirement did not update cache/namespace")
	}
	merge(t, r, j)
	if r.Current().Len() != 1 || !before.HasName(activation.VNode.Name) {
		t.Fatal("old activation resurrected or old snapshot mutated")
	}
}

func TestCachedCurrentConcurrentReadersAndMerge(t *testing.T) {
	root, g, j, k := fixture(t)
	r := replica(t, root, g)
	var wg sync.WaitGroup
	for reader := 0; reader < 8; reader++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				v := r.Current()
				v.Remove(root.Name)
				if _, err := r.Route(root.ID); err != nil {
					t.Error(err)
				}
				_ = r.Digest()
			}
		}()
	}
	for i := 0; i < 30; i++ {
		merge(t, r, k)
		merge(t, r, j)
	}
	wg.Wait()
	if r.Current().Len() != 3 {
		t.Fatal("final membership did not converge")
	}
}

// Synthetic ready membership isolates Current's projection cost. Protocol
// validity and publication are checked above with real certified histories.
func benchmarkCachedMembership(b *testing.B, n int) *TopologyReplica {
	root := protocol.VNodeDescriptor{Name: "root", ID: protocol.ID{1}}
	r, err := NewTopologyReplica(root, Genesis{Cluster: "benchmark", Holder: Holder{"root", "root", "disk-root"}})
	if err != nil {
		b.Fatal(err)
	}
	for i := 1; i < n; i++ {
		var id protocol.ID
		binary.BigEndian.PutUint32(id[8:], uint32(i))
		name := fmt.Sprintf("node-%04d", i)
		dot := Dot{name, 1}
		r.records[dot] = ActivationRecord{VNode: protocol.VNodeDescriptor{Name: name, ID: id}, Holder: Holder{name, name, name}, Op: dot}
		r.ready[dot] = true
	}
	r.view, err = r.current(r.ready)
	if err != nil {
		b.Fatal(err)
	}
	return r
}
func legacyCurrentForBenchmark(r *TopologyReplica) *protocol.View {
	v := protocol.NewView(0)
	_ = v.Add(r.root.Name, r.root.ID)
	for dot := range r.ready {
		if rec, ok := r.records[dot]; ok {
			_ = v.Add(rec.VNode.Name, rec.VNode.ID)
		}
	}
	sort.Slice(v.Active, func(i, j int) bool { return v.Active[i].Name < v.Active[j].Name })
	return v
}

var currentBenchmarkSink *protocol.View

func BenchmarkTopologyCurrentCachedVsLegacy(b *testing.B) {
	for _, n := range []int{16, 64, 256, 1024} {
		r := benchmarkCachedMembership(b, n)
		b.Run(fmt.Sprintf("cached/%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				currentBenchmarkSink = r.Current()
			}
		})
		b.Run(fmt.Sprintf("legacy/%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				currentBenchmarkSink = legacyCurrentForBenchmark(r)
			}
		})
	}
}
