package indexus

import (
	"fmt"
	"github.com/indexus/go-indexus-core/internal/storage"
	"math/rand"
	"strings"
	"testing"

	"github.com/indexus/go-indexus-core/internal/tree"
)

func singleSummaryTree() *summaryTree {
	v := tree.NewView(0)
	_ = v.Add("self", ID{1})
	return newSummaryTree(v, "self")
}
func TestRadixSummariesMatchEveryLogicalPrefix(t *testing.T) {
	tree := singleSummaryTree()
	rng := rand.New(rand.NewSource(77))
	values := map[string]int{}
	for i := 0; i < 2000; i++ {
		path := fmt.Sprintf("a%015x", rng.Uint64()>>8)
		values[path] = i + 1
		tree.setDirect("RadixTest0000001", path, NewAbelian(1, []float64{float64(i + 1)}), 1)
	}
	tree.recompute()
	if tree.nodes >= len(values)*2 {
		t.Fatalf("unary expansion: %d nodes for %d points", tree.nodes, len(values))
	}
	for key := range values {
		for depth := 0; depth <= len(key); depth++ {
			prefix := key[:depth]
			count, sum := 0, 0
			for path, value := range values {
				if strings.HasPrefix(path, prefix) {
					count++
					sum += value
				}
			}
			got := tree.lookup("RadixTest0000001", summaryLocation(prefix))
			if got == nil || got.total.Count() != count || got.total.Metric(0) != float64(sum) {
				t.Fatalf("prefix %q: got %v want %d/%d", prefix, got, count, sum)
			}
		}
	}
}
func TestRadixForeignAggregateCutsOffLocalDescendants(t *testing.T) {
	tree := &summaryTree{roots: map[string]*summaryZone{}, boundaries: map[Key]*summaryZone{}}
	tree.own = func(_ string, p string) bool { return p == "" || strings.HasPrefix(p, "abc") }
	leaf := tree.setDirect("c", "abcdef", NewAbelian(1, []float64{5}), 1)
	tree.remoteValue(Key{Collection: "c", Location: "a"}, summaryContribution{value: NewAbelian(2, []float64{12})})
	tree.recompute()
	if tree.lookup("c", "@").total.Metric(0) != 12 || leaf.total.Metric(0) != 5 {
		t.Fatal("overlapped authoritative subtrees")
	}
	if _, ok := tree.boundaries[Key{Collection: "c", Location: "abc"}]; !ok {
		t.Fatal("missing immediate remote-parent boundary")
	}
}
func TestCompactReadsDoNotMaterializeUnaryPrefixes(t *testing.T) {
	t.Setenv("INDEXUS_STORAGE_ENGINE", storage.EngineBbolt) // it counts the radix nodes, which zonelog does without
	n := newNodeOn(t, 64)
	if err := n.New(&Item{Collection: "RadixTest0000001", Location: "abcdefghijklmnop", Id: "one", Metrics: []float64{7}}, "@", nil); err != nil {
		t.Fatal(err)
	}
	if !n.meshEnsureSummary() {
		t.Fatal("not ready")
	}
	before := n.mesh.summaries.nodes
	for depth := 0; depth < 16; depth++ {
		prefix := summaryLocation("abcdefghijklmnop"[:depth])
		set, ok := n.meshSetFromSummary("RadixTest0000001", prefix)
		if !ok || set.Count() != 1 || set.Abelian().Metric(0) != 7 {
			t.Fatalf("zoom %d: %v", depth, set)
		}
	}
	if n.mesh.summaries.nodes != before || before != 2 {
		t.Fatalf("zoom allocated summaries: %d -> %d", before, n.mesh.summaries.nodes)
	}
}
func BenchmarkCompactSummaryBuild(b *testing.B) {
	paths := make([]string, 10000)
	for i := range paths {
		paths[i] = fmt.Sprintf("a%015x", i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tree := singleSummaryTree()
		for _, p := range paths {
			tree.setDirect("RadixTest0000001", p, NewAbelian(1, []float64{1, 2, 3, 4, 5}), 1)
		}
		tree.recompute()
		b.ReportMetric(float64(tree.nodes)/float64(len(paths)), "nodes/point")
	}
}
