package causal

import (
	"reflect"
	"testing"

	"github.com/indexus/go-indexus-core/internal/tree"
)

func TestReplicaProofQueriesReturnOnlyDetachedTerminalGrants(t *testing.T) {
	root, g, j, k := fixture(t)
	r := replica(t, root, g)
	merge(t, r, k)
	merge(t, r, j)
	reference, _ := NewAuthority(g)
	if err := reference.Merge(append(j.Certificates, k.Certificates...)); err != nil {
		t.Fatal(err)
	}
	for key := 0; key < 256; key++ {
		id := tree.ID{byte(key), 17}
		leaves, err := r.Leaves(tree.Point(id))
		if err != nil || len(leaves) != 1 {
			t.Fatalf("key %d: %v %v", key, leaves, err)
		}
		holder, token, err := r.HolderOf(id)
		if err != nil || token != leaves[0] {
			t.Fatal("resolver did not return its unique terminal token")
		}
		if _, consumed := reference.Successor(token); consumed {
			t.Fatal("terminal token has a successor")
		}
		grant, err := r.Grant(token)
		want, e := reference.Grant(token)
		if err != nil || e != nil || grant != want || grant.Holder != holder {
			t.Fatalf("proof lookup changed: %+v %+v", grant, want)
		}
		// Independent XOR over the complete bounded domain, not View.Owner/Cell.
		winner := root
		for _, v := range []tree.VNodeDescriptor{j.Activations[0].VNode, k.Activations[0].VNode} {
			if byte(key)^v.ID[0] < byte(key)^winner.ID[0] {
				winner = v
			}
		}
		if holder.VNode != winner.Name {
			t.Fatalf("key %d: %s, want %s", key, holder.VNode, winner.Name)
		}
		leaves[0] = Token{}
		grant.Holder.Storage = "forged"
		grant.Region.Value[0] ^= 255
		again, _ := r.Grant(token)
		if again != want {
			t.Fatal("query result mutated certified facts")
		}
	}
	before, _ := r.Leaves(tree.Region{})
	for _, token := range before {
		if token == g.Token() {
			t.Fatal("consumed genesis returned as terminal")
		}
	}
	saved := append([]Token(nil), before...)
	before[0] = Token{}
	after, _ := r.Leaves(tree.Region{})
	if !reflect.DeepEqual(after, saved) {
		t.Fatal("terminal token slice escaped the graph")
	}
}
