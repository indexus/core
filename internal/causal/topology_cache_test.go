package causal

import (
	"encoding/binary"
	"fmt"
	"sort"
	"sync"
	"testing"

	"github.com/indexus/go-indexus-core/internal/tree"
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
	certificate := Certificate{Cluster: g.Cluster, Operation: "move-root", Previous: g.Token(), From: g.Holder, Outputs: []Grant{{Region: tree.Region{}, Holder: target}}}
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
	if holder, _, err := r.Placement(activation.VNode.Name); err != nil || holder != activation.Holder {
		t.Fatal("retirement discarded historical placement")
	}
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
	root := tree.VNodeDescriptor{Name: "root", ID: tree.ID{1}}
	r, err := NewTopologyReplica(root, Genesis{Cluster: "benchmark", Holder: Holder{"root", "root", "disk-root"}})
	if err != nil {
		b.Fatal(err)
	}
	for i := 1; i < n; i++ {
		var id tree.ID
		binary.BigEndian.PutUint32(id[8:], uint32(i))
		name := fmt.Sprintf("node-%04d", i)
		dot := Dot{name, 1}
		r.records[dot] = ActivationRecord{VNode: tree.VNodeDescriptor{Name: name, ID: id}, Holder: Holder{name, name, name}, Op: dot}
		r.ready[dot] = true
	}
	r.view, err = r.current(r.ready)
	r.placements, r.forwarding = r.buildPlacements()
	if err != nil {
		b.Fatal(err)
	}
	return r
}
func legacyCurrentForBenchmark(r *TopologyReplica) *tree.View {
	v := tree.NewView(0)
	_ = v.Add(r.root.Name, r.root.ID)
	for dot := range r.ready {
		if rec, ok := r.records[dot]; ok {
			_ = v.Add(rec.VNode.Name, rec.VNode.ID)
		}
	}
	sort.Slice(v.Active, func(i, j int) bool { return v.Active[i].Name < v.Active[j].Name })
	return v
}

var currentBenchmarkSink *tree.View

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

func placementMoveFixture(t *testing.T) (*TopologyReplica, TopologyDelta, Holder) {
	t.Helper()
	root, g, _, _ := fixture(t)
	first := Holder{root.Name, "host-first", "disk-first"}
	second := Holder{root.Name, "host-second", "disk-second"}
	c1 := Certificate{Cluster: g.Cluster, Operation: "move-first", Previous: g.Token(), From: g.Holder, Outputs: []Grant{{Region: tree.Region{}, Holder: first}}}
	c2 := Certificate{Cluster: g.Cluster, Operation: "move-second", Previous: Token{c1.Digest(), 0}, From: first, Outputs: []Grant{{Region: tree.Region{}, Holder: second}}}
	p1 := PlacementRecord{VNode: root.Name, Operation: "move-first", Previous: placementOrigin(g.Holder), From: g.Holder, To: first, Proof: []Token{{c1.Digest(), 0}}}
	p2 := PlacementRecord{VNode: root.Name, Operation: "move-second", Previous: p1.Digest(), From: first, To: second, Proof: []Token{{c2.Digest(), 0}}}
	return replica(t, root, g), TopologyDelta{Certificates: []Certificate{c2, c1}, Placements: []PlacementRecord{p2, p1}}, second
}

func TestPlacementCacheMatchesChainOracleAfterReorderingAndReplay(t *testing.T) {
	r, delta, last := placementMoveFixture(t)
	merge(t, r, delta)
	for name := range r.placements {
		holder, tip, err := r.Placement(name)
		expected, expectedTip, oracleErr := r.placement(name)
		if err != nil || oracleErr != nil || holder != expected || tip != expectedTip || holder != last {
			t.Fatalf("placement differs from chain oracle: %+v %+v %v %v", holder, expected, err, oracleErr)
		}
	}
	before := r.placements[r.root.Name]
	merge(t, r, delta)
	bad := delta.Placements[0]
	bad.To.Host = "conflict"
	if err := r.Merge(TopologyDelta{Placements: []PlacementRecord{bad}}); err == nil {
		t.Fatal("conflicting placement accepted")
	}
	if r.placements[r.root.Name] != before {
		t.Fatal("invalid merge or replay changed head")
	}
	if _, _, err := r.Placement("unknown"); err != ErrDependency {
		t.Fatal("unknown holder accepted")
	}
}

func TestPlacementCacheConcurrentMOVEAndRoute(t *testing.T) {
	r, delta, last := placementMoveFixture(t)
	initial := r.authority.Genesis.Holder
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				h, err := r.Route(r.root.ID)
				if err != nil || (h != initial && h != last) {
					t.Errorf("partial MOVE route: %+v %v", h, err)
				}
				view := r.Current()
				view.Remove(r.root.Name)
				_, _, _ = r.Placement(r.root.Name)
			}
		}()
	}
	for i := 0; i < 20; i++ {
		merge(t, r, delta)
	}
	wg.Wait()
}

var routeBenchmarkSink Holder
var placementTipBenchmarkSink Digest

// Unlike the Current projection fixture, routing benchmarks build a fully
// validated history: each activation has its own certified zone acquisition.
func benchmarkValidatedRouteMembership(b *testing.B, n int) *TopologyReplica {
	b.Helper()
	root := tree.VNodeDescriptor{Name: "root", ID: tree.ID{1}}
	g := Genesis{Cluster: "route-benchmark", Holder: Holder{"root", "root", "disk-root"}}
	r, err := NewTopologyReplica(root, g)
	if err != nil {
		b.Fatal(err)
	}
	var delta TopologyDelta
	for i := 1; i < n; i++ {
		var id tree.ID
		binary.BigEndian.PutUint32(id[8:], uint32(i))
		zone, err := tree.NewZoneKey("0000000000000001", tree.EncodeName(id))
		if err != nil {
			b.Fatal(err)
		}
		name := fmt.Sprintf("node-%04d", i)
		holder := Holder{name, name, "disk-" + name}
		delta.ZoneTransfers = append(delta.ZoneTransfers, ZoneTransfer{DataDigest: Hash("fixture frozen bytes"), Operation: name, Zone: zone, From: g.Holder, To: holder})
		delta.Activations = append(delta.Activations, ActivationRecord{VNode: tree.VNodeDescriptor{Name: name, ID: zone.ID}, Op: Dot{holder.Storage, 1}, Holder: holder, ZoneProof: []ZoneRef{zone}})
	}
	if err := r.Merge(delta); err != nil {
		b.Fatal(err)
	}
	if r.Current().Len() != n {
		b.Fatal("routing fixture did not fully activate")
	}
	return r
}

func BenchmarkTopologyRouteCachedVsScanOracle(b *testing.B) {
	for _, n := range []int{16, 64, 256, 1024} {
		r := benchmarkValidatedRouteMembership(b, n)
		// One query per live member prevents measuring only the root's O(1) origin.
		zones := make([]tree.ID, n)
		for i, d := range r.view.Active {
			zones[i] = d.ID
		}
		for _, zone := range zones {
			got, e := r.Route(zone)
			name, _ := r.view.OwnerName(zone)
			want, _, e2 := r.placement(name)
			if e != nil || e2 != nil || got != want {
				b.Fatal("route oracle mismatch")
			}
		}
		b.Run(fmt.Sprintf("cached-route/%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var err error
				routeBenchmarkSink, err = r.Route(zones[i%n])
				if err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("owner-plus-placement-scan/%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				r.mu.RLock()
				name, _ := r.view.OwnerName(zones[i%n])
				var err error
				routeBenchmarkSink, placementTipBenchmarkSink, err = r.placement(name)
				r.mu.RUnlock()
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestForwardPlacementAdvancesOnlyAcceptedPredecessors(t *testing.T) {
	r, delta, last := placementMoveFixture(t)
	initial := r.authority.Genesis.Holder
	old := r.Clone()
	if got := r.ForwardPlacement(last); got != last {
		t.Fatal("future receiver was downgraded to old placement")
	}
	merge(t, r, delta)
	for _, move := range delta.Placements {
		if got := r.ForwardPlacement(move.From); got != last {
			t.Fatalf("known old endpoint did not advance: %+v", got)
		}
	}
	unknown := last
	unknown.Storage = "not-in-chain"
	if got := r.ForwardPlacement(unknown); got != unknown {
		t.Fatal("unknown incarnation inferred to be a predecessor")
	}
	if old.ForwardPlacement(initial) != initial || r.Clone().ForwardPlacement(initial) != last {
		t.Fatal("placement forwarding escaped its immutable snapshot")
	}
}
