package causal

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"testing"

	"github.com/indexus/go-indexus-core/internal/tree"
)

// growCanonical builds n vnodes by donor-only hot splits (J = D xor e_b), each
// consuming the donor's own grant, as the mesh does. It returns the closure.
func growCanonical(t testing.TB, n int) (*TopologyReplica, tree.VNodeDescriptor, Genesis, map[string]tree.Region) {
	t.Helper()
	type leaf struct {
		vnode  tree.VNodeDescriptor
		holder Holder
		token  Token
		region tree.Region
		depth  uint8
	}
	root := tree.VNodeDescriptor{Name: "D", ID: tree.ID{11: 1}}
	genesis := Genesis{Cluster: "scale", Holder: Holder{"D", "d", "disk-D"}}
	replica, err := NewTopologyReplica(root, genesis)
	if err != nil {
		t.Fatal(err)
	}
	leaves := []leaf{{root, genesis.Holder, genesis.Token(), tree.Region{}, 0}}
	for len(leaves) < n {
		d := leaves[0]
		id, _ := tree.HotSplitAddress(d.vnode.ID, d.depth)
		vnode := tree.VNodeDescriptor{Name: tree.EncodeName(id), ID: id}
		holder := Holder{vnode.Name, vnode.Name, "disk-" + vnode.Name}
		taken, kept := d.region, d.region
		taken.Mask = tree.SetBit(taken.Mask, d.depth, 1)
		taken.Value = tree.SetBit(taken.Value, d.depth, tree.Bit(id, d.depth))
		kept.Mask = taken.Mask
		kept.Value = tree.SetBit(kept.Value, d.depth, tree.Bit(d.vnode.ID, d.depth))
		c := Certificate{Cluster: genesis.Cluster, Operation: vnode.Name, Previous: d.token, From: d.holder, Outputs: []Grant{{taken, holder}, {kept, d.holder}}}
		activation := ActivationRecord{VNode: vnode, Holder: holder, Op: Dot{holder.Storage, 1}, Proof: []Token{{c.Digest(), 0}}}
		if err := replica.Merge(TopologyDelta{Certificates: []Certificate{c}, Activations: []ActivationRecord{activation}}); err != nil {
			t.Fatal(err)
		}
		leaves = append(leaves[1:], leaf{d.vnode, d.holder, Token{c.Digest(), 1}, kept, d.depth + 1}, leaf{vnode, holder, Token{c.Digest(), 0}, taken, d.depth + 1})
	}
	grants := map[string]tree.Region{}
	for _, l := range leaves {
		grants[l.vnode.Name] = l.region
	}
	return replica, root, genesis, grants
}

// Canonical growth keeps the two descriptions of the partition equal: the XOR
// owner is the authority holder, and every XOR cell is exactly its grant.
func TestCanonicalGrowthKeepsOwnerAndHolderEqual(t *testing.T) {
	replica, _, _, grants := growCanonical(t, 256)
	view := replica.Current()
	for name, grant := range grants {
		if cell, err := tree.Cell(view, name); err != nil || cell != grant {
			t.Fatalf("cell of %s differs from its grant: %v", name, err)
		}
	}
	rng := rand.New(rand.NewSource(7))
	for i := 0; i < 4096; i++ {
		var key tree.ID
		rng.Read(key[:])
		holder, _, err := replica.HolderOf(key)
		if owner, _ := view.OwnerName(key); err != nil || owner != holder.VNode {
			t.Fatalf("owner %s, holder %s: %v", owner, holder.VNode, err)
		}
	}
}

// Knowledge must stay linear in the cluster: a fact that embeds a frontier
// or any other per-vnode structure makes the closure quadratic again.
func TestKnowledgeGrowsLinearly(t *testing.T) {
	size := func(n int) float64 {
		replica, _, _, _ := growCanonical(t, n)
		raw, err := json.Marshal(replica.DeltaSince(nil))
		if err != nil {
			t.Fatal(err)
		}
		return float64(len(raw)) / float64(n)
	}
	small, large := size(64), size(512)
	if large > 1.5*small {
		t.Fatalf("bytes per vnode grew from %.0f at 64 to %.0f at 512", small, large)
	}
}

// Storage rebuilds a replica from its persisted closure. Compare sizes: the
// target is a constant time per vnode, up to the logarithm of sorting.
func BenchmarkTopologyRebuild(b *testing.B) {
	for _, n := range []int{64, 256, 1024} {
		replica, root, genesis, _ := growCanonical(b, n)
		delta := replica.DeltaSince(nil)
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				fresh, _ := NewTopologyReplica(root, genesis)
				if err := fresh.Merge(delta); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkHolderOf(b *testing.B) {
	replica, _, _, _ := growCanonical(b, 1024)
	var key tree.ID
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key[0], key[1] = byte(i), byte(i>>8)
		if _, _, err := replica.HolderOf(key); err != nil {
			b.Fatal(err)
		}
	}
}

// HOT-1 without a view. The guard is read from the donor's own terminal grant:
// g = 1 + its deepest constrained bit. Every vnode inside that grant entered it
// through a certificate the donor issued, so no competitor can be hidden, and
// splits of different grants commute. No splitter consults a membership view.
func TestHOT1_GrantGuardNeedsNoView(t *testing.T) {
	for seed := int64(0); seed < 40; seed++ {
		rng := rand.New(rand.NewSource(seed))
		type leaf struct {
			vnode  tree.VNodeDescriptor
			region tree.Region
		}
		leaves := []leaf{{tree.VNodeDescriptor{Name: "D", ID: tree.ID{11: 1}}, tree.Region{}}}
		for len(leaves) < 120 {
			i := rng.Intn(len(leaves))
			d := leaves[i]
			guard := uint8(0)
			for bit := uint8(0); bit < tree.Size*8; bit++ {
				if tree.Bit(d.region.Mask, bit) == 1 {
					guard = bit + 1
				}
			}
			b := guard + uint8(rng.Intn(3)) // any b >= guard is legal, not only the first
			if b >= tree.Size*8-1 {
				continue
			}
			id, err := tree.HotSplitAddress(d.vnode.ID, b)
			if err != nil {
				continue
			}
			taken, kept := d.region, d.region
			taken.Mask = tree.SetBit(taken.Mask, b, 1)
			taken.Value = tree.SetBit(taken.Value, b, tree.Bit(id, b))
			kept.Mask = taken.Mask
			kept.Value = tree.SetBit(kept.Value, b, tree.Bit(d.vnode.ID, b))
			leaves[i].region = kept
			leaves = append(leaves, leaf{tree.VNodeDescriptor{Name: tree.EncodeName(id), ID: id}, taken})
		}
		view := tree.NewView(0)
		for _, l := range leaves {
			if err := view.Add(l.vnode.Name, l.vnode.ID); err != nil {
				t.Fatal(err)
			}
		}
		for _, l := range leaves {
			if cell, err := tree.Cell(view, l.vnode.Name); err != nil || cell != l.region {
				t.Fatalf("seed %d: grant of %s is not its XOR cell", seed, l.vnode.Name)
			}
		}
	}
}
