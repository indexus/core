package causal

import (
	"fmt"
	"testing"

	"github.com/indexus/go-indexus-core/internal/protocol"
)

func benchmarkInsertTopology(b *testing.B) *TopologyReplica {
	b.Helper()
	root := protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{0, 1}}
	g := Genesis{Cluster: "test", Holder: Holder{"D", "d", "disk-d"}}
	r, err := NewTopologyReplica(root, g)
	if err != nil {
		b.Fatal(err)
	}
	remaining := Region{}
	previous := g.Token()
	deps := Frontier{}
	for bit := uint8(0); bit < 8; bit++ {
		n := protocol.VNodeDescriptor{Name: fmt.Sprintf("J%d", bit), ID: protocol.SetBit(root.ID, bit, 1)}
		h := Holder{n.Name, n.Name, "disk-" + n.Name}
		taken, kept := remaining, remaining
		taken.Mask = protocol.SetBit(taken.Mask, bit, 1)
		taken.Value = protocol.SetBit(taken.Value, bit, 1)
		kept.Mask = protocol.SetBit(kept.Mask, bit, 1)
		c := Certificate{Cluster: g.Cluster, Operation: n.Name, Previous: previous, From: g.Holder, Outputs: []Grant{{taken, h}, {kept, g.Holder}}}
		delta := TopologyDelta{Certificates: []Certificate{c}, Activations: []ActivationRecord{{VNode: n, Holder: h, Op: Dot{h.Storage, 1}, Dependencies: deps, Proof: []Token{{c.Digest(), 0}}}}}
		if err := r.Merge(delta); err != nil {
			b.Fatal(err)
		}
		previous, remaining = Token{c.Digest(), 1}, kept
		deps = r.Frontier()
	}
	return r
}

// Each direct write reply carries proof closure. Replaying an unchanged
// history must be cheap enough not to serialize writers behind revalidation.
func BenchmarkTopologyDuplicateMerge(b *testing.B) {
	r := benchmarkInsertTopology(b)
	delta := r.DeltaSince(nil)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := r.Merge(delta); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTopologyKnowledgeClosure(b *testing.B) {
	r := benchmarkInsertTopology(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = r.DeltaSince(nil)
	}
}
