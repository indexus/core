package causal

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/indexus/go-indexus-core/internal/tree"
)

// randomAuthority splits random leaves on a free bit of the first two bytes,
// so chains get several levels deep and leaves of very different sizes.
func randomAuthority(t *testing.T, rng *rand.Rand, splits int) *Authority {
	t.Helper()
	genesis := Genesis{Cluster: "test", Holder: Holder{"G", "g", "disk-g"}}
	a, err := NewAuthority(genesis)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < splits; i++ {
		leaves, err := a.Leaves(tree.Region{})
		if err != nil {
			t.Fatal(err)
		}
		token := leaves[rng.Intn(len(leaves))]
		parent, err := a.Grant(token)
		if err != nil {
			t.Fatal(err)
		}
		var free []int
		for bit := 0; bit < 16; bit++ {
			if parent.Region.Mask[bit/8]&(1<<(bit%8)) == 0 {
				free = append(free, bit)
			}
		}
		if len(free) == 0 {
			continue
		}
		bit := free[rng.Intn(len(free))]
		outputs := make([]Grant, 2)
		for side := range outputs {
			region := parent.Region
			region.Mask[bit/8] |= 1 << (bit % 8)
			if side == 1 {
				region.Value[bit/8] |= 1 << (bit % 8)
			}
			name := fmt.Sprintf("V%d", rng.Intn(5))
			outputs[side] = Grant{Region: region, Holder: Holder{name, "h-" + name, "disk-" + name}}
		}
		if rng.Intn(3) == 0 {
			outputs[0].Holder = parent.Holder
		}
		c := Certificate{Cluster: "test", Operation: fmt.Sprintf("split-%d", i), Previous: token, From: parent.Holder, Outputs: outputs}
		if err := a.Add(c); err != nil {
			t.Fatal(err)
		}
	}
	return a
}

// The index must answer exactly what the proof-graph walk answers, for every
// id, with and without zone transfers (pending ones redirect, completed ones
// and ones of another collection do not).
func TestHolderIndexMatchesProofGraphWalk(t *testing.T) {
	rng := rand.New(rand.NewSource(5))
	for trial := 0; trial < 30; trial++ {
		a := randomAuthority(t, rng, 1+trial)
		for i := 0; i < 6; i++ {
			id := tree.ID{byte(rng.Intn(256)), byte(rng.Intn(256))}
			holder, _, err := a.HolderOf(id)
			if err != nil {
				t.Fatal(err)
			}
			operation := fmt.Sprintf("zone-%d", i)
			if i%3 == 0 {
				operation = "split-0" // completed by a region certificate
			}
			z := ZoneTransfer{Operation: operation, Zone: tree.ZoneKey{Collection: "c", Location: fmt.Sprint(i), ID: id}, From: holder, To: Holder{"T", "t", "disk-t"}}
			a.putZone(z.Digest(), z) // the writer that keeps byZone in step
		}
		index, err := newHolderIndex(a)
		if err != nil {
			t.Fatal(err)
		}
		for key := 0; key < 1<<16; key += 1 + rng.Intn(97) {
			id := tree.ID{byte(key), byte(key >> 8)}
			for _, zone := range []tree.ZoneKey{{ID: id}, {Collection: "c", Location: "0", ID: id}, {Collection: "c", Location: "1", ID: id}, {Collection: "d", Location: "1", ID: id}} {
				wantHolder, wantToken, wantErr := a.holderOf(id, zone.Collection, zone.Location)
				gotHolder, gotToken, gotErr := index.holderOf(id, zone.Collection, zone.Location)
				if wantHolder != gotHolder || wantToken != gotToken || (wantErr == nil) != (gotErr == nil) {
					t.Fatalf("trial %d id %x zone %+v: index %+v %v %v, walk %+v %v %v", trial, id, zone, gotHolder, gotToken, gotErr, wantHolder, wantToken, wantErr)
				}
			}
		}
	}
}

// A merge publishes a new authority: the replica must stop answering from the
// index of the old one.
func TestHolderIndexFollowsReplicaMerge(t *testing.T) {
	root, g, j, k := fixture(t)
	r := replica(t, root, g)
	id := tree.ID{64, 1} // K's own id: the genesis holder's before K joins
	before, _, err := r.HolderOf(id)
	if err != nil || before != g.Holder {
		t.Fatalf("before join: %+v %v", before, err)
	}
	merge(t, r, j)
	merge(t, r, k)
	after, _, err := r.HolderOf(id)
	if err != nil || after.VNode != "K" {
		t.Fatalf("after join: %+v %v", after, err)
	}
	for key := 0; key < 256; key++ {
		id := tree.ID{byte(key), 1}
		want, wantToken, wantErr := r.authority.HolderOf(id)
		got, gotToken, gotErr := r.HolderOf(id)
		if want != got || wantToken != gotToken || (wantErr == nil) != (gotErr == nil) {
			t.Fatalf("id %x: replica %+v, walk %+v", id, got, want)
		}
	}
}
