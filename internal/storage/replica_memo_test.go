package storage

import (
	"fmt"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// canonicalState grows n vnodes by donor-only hot splits, as the mesh does.
func canonicalState(t testing.TB, n int) (CausalState, []causal.TopologyDelta) {
	t.Helper()
	root := protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{11: 1}}
	genesis := causal.Genesis{Cluster: "memo", Holder: causal.Holder{VNode: "D", Host: "d", Storage: "disk-D"}}
	replica, err := causal.NewTopologyReplica(root, genesis)
	if err != nil {
		t.Fatal(err)
	}
	type leaf struct {
		vnode  protocol.VNodeDescriptor
		holder causal.Holder
		token  causal.Token
		region causal.Region
		depth  uint8
	}
	leaves := []leaf{{root, genesis.Holder, genesis.Token(), causal.Region{}, 0}}
	var steps []causal.TopologyDelta
	for len(leaves) < n {
		d := leaves[0]
		id, _ := tree.HotSplitAddress(d.vnode.ID, d.depth)
		vnode := protocol.VNodeDescriptor{Name: protocol.EncodeName(id), ID: id}
		holder := causal.Holder{VNode: vnode.Name, Host: vnode.Name, Storage: "disk-" + vnode.Name}
		taken, kept := d.region, d.region
		taken.Mask = tree.SetBit(taken.Mask, d.depth, 1)
		taken.Value = tree.SetBit(taken.Value, d.depth, tree.Bit(id, d.depth))
		kept.Mask = taken.Mask
		kept.Value = tree.SetBit(kept.Value, d.depth, tree.Bit(d.vnode.ID, d.depth))
		c := causal.Certificate{Cluster: genesis.Cluster, Operation: vnode.Name, Previous: d.token, From: d.holder, Outputs: []causal.Grant{{Region: taken, Holder: holder}, {Region: kept, Holder: d.holder}}}
		step := causal.TopologyDelta{Certificates: []causal.Certificate{c}, Activations: []causal.ActivationRecord{{VNode: vnode, Holder: holder, Op: causal.Dot{Actor: holder.Storage, Sequence: 1}, Proof: []causal.Token{{Certificate: c.Digest(), Index: 0}}}}}
		if err := replica.Merge(step); err != nil {
			t.Fatal(err)
		}
		steps = append(steps, step)
		leaves = append(leaves[1:], leaf{d.vnode, d.holder, causal.Token{Certificate: c.Digest(), Index: 1}, kept, d.depth + 1}, leaf{vnode, holder, causal.Token{Certificate: c.Digest(), Index: 0}, taken, d.depth + 1})
	}
	return CausalState{Root: root, Genesis: genesis, Delta: replica.DeltaSince(nil)}, steps
}

// A memoized replica is handed out as an independent clone: merging into one
// result changes neither the next result nor a replica handed out earlier.
func TestReplicaMemoHandsOutIndependentClones(t *testing.T) {
	state, steps := canonicalState(t, 9)
	last := steps[len(steps)-1]
	state.Delta = causal.TopologyDelta{}
	for _, step := range steps[:len(steps)-1] {
		state.Delta.Certificates = append(state.Delta.Certificates, step.Certificates...)
		state.Delta.Activations = append(state.Delta.Activations, step.Activations...)
	}
	first, err := state.Replica()
	if err != nil {
		t.Fatal(err)
	}
	held, err := state.Replica()
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Merge(last); err != nil {
		t.Fatal(err)
	}
	again, err := state.Replica()
	if err != nil {
		t.Fatal(err)
	}
	if first.Current().Len() != 9 || again.Current().Len() != 8 || held.Current().Len() != 8 {
		t.Fatalf("clones share state: %d %d %d", first.Current().Len(), again.Current().Len(), held.Current().Len())
	}
	if again.Digest() != held.Digest() || len(again.DeltaSince(nil).Certificates) != 7 {
		t.Fatal("memoized replica changed after a clone merged")
	}
}

// Every mesh phase and handoff transaction reads CausalState.Replica.
func BenchmarkCausalStateReplica(b *testing.B) {
	for _, n := range []int{64, 256, 1024} {
		state, _ := canonicalState(b, n)
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				if _, err := state.Replica(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
