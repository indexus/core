package causal

import (
	"errors"
	"math/rand"
	"testing"

	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/tree"
)

func randomID(rng *rand.Rand) tree.ID {
	var id tree.ID
	rng.Read(id[:])
	// Concentrate IDs in a few leading bits so that cells are deep and share
	// prefixes, as split addresses do.
	id[0] &= 0x0f
	return id
}

// subcube returns a random non-empty cube inside region.
func subcube(rng *rand.Rand, region tree.Region) tree.Region {
	out := region
	for bit := uint8(0); bit < tree.Size*8; bit++ {
		if tree.Bit(out.Mask, bit) == 0 && rng.Intn(8) == 0 {
			out.Mask = tree.SetBit(out.Mask, bit, 1)
			out.Value = tree.SetBit(out.Value, bit, uint8(rng.Intn(2)))
		}
	}
	return out
}

// ACT-1 in its least context. Adding vnodes only shrinks a cell (ADD-1), so
// the cell of v among {root, v} contains its cell in every view holding root
// and v. A proof piece that meets the real cell therefore meets the cell of
// the empty dependency context: an activation needs no causal frontier.
func TestACT1_EmptyContextAcceptsEveryHonestProof(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	for trial := 0; trial < 2000; trial++ {
		root := tree.VNodeDescriptor{Name: "root", ID: randomID(rng)}
		view := tree.NewView(0)
		_ = view.Add(root.Name, root.ID)
		for i := 0; i < 1+rng.Intn(40); i++ {
			_ = view.Add(tree.EncodeName(tree.ID{11: byte(i)})+string(rune('a'+i%26)), randomID(rng))
		}
		for _, v := range view.Active {
			if v.Name == root.Name {
				continue
			}
			minimal := tree.NewView(0)
			_ = minimal.Add(root.Name, root.ID)
			_ = minimal.Add(v.Name, v.ID)
			cell, _ := tree.Cell(view, v.Name)
			least, _ := tree.Cell(minimal, v.Name)
			if inside, ok := cell.Intersect(least); !ok || inside != cell {
				t.Fatalf("trial %d: cell of %s is not inside its least-context cell", trial, v.Name)
			}
			piece := subcube(rng, cell)
			if !Reaches(least, []tree.Region{piece}) {
				t.Fatalf("trial %d: honest proof refused in the empty context", trial)
			}
		}
	}
}

type historyFact struct {
	delta TopologyDelta
	full  ActivationRecord // the same activation with the publisher's frontier
}

// mixedHistory grows a cluster by canonical hot splits and by joins of
// arbitrary IDs, each join taking one leaf's share of its new XOR cell, as
// Join does. Activations carry no dependency; full keeps the frontier the
// publisher had, which is what the mesh sent before.
func mixedHistory(t *testing.T, rng *rand.Rand, n int) (tree.VNodeDescriptor, Genesis, []historyFact) {
	t.Helper()
	root := tree.VNodeDescriptor{Name: "D", ID: tree.ID{11: 1}}
	genesis := Genesis{Cluster: "mixed", Holder: Holder{"D", "d", "disk-D"}}
	source, err := NewTopologyReplica(root, genesis)
	if err != nil {
		t.Fatal(err)
	}
	var facts []historyFact
	for source.Current().Len() < n {
		view := source.Current()
		var vnode tree.VNodeDescriptor
		if rng.Intn(2) == 0 { // canonical split of the holder of a random point
			var point tree.ID
			rng.Read(point[:])
			donor, token, err := source.HolderOf(point)
			if err != nil {
				t.Fatal(err)
			}
			grant, _ := source.Grant(token)
			id, _ := view.IDOf(donor.VNode)
			if !grant.Region.Contains(id) {
				continue
			}
			guard := uint8(0)
			for bit := uint8(0); bit < tree.Size*8; bit++ {
				if tree.Bit(grant.Region.Mask, bit) == 1 {
					guard = bit + 1
				}
			}
			split, err := tree.HotSplitAddress(id, guard+uint8(rng.Intn(2)))
			if err != nil || view.HasID(split) {
				continue
			}
			vnode = tree.VNodeDescriptor{Name: tree.EncodeName(split), ID: split}
		} else {
			id := randomID(rng)
			if view.HasID(id) || id.IsZero() {
				continue
			}
			vnode = tree.VNodeDescriptor{Name: tree.EncodeName(id), ID: id}
		}
		next := view.Clone()
		if err := next.Add(vnode.Name, vnode.ID); err != nil {
			continue
		}
		cell, _ := tree.Cell(next, vnode.Name)
		leaves, _ := source.Leaves(cell)
		token := leaves[rng.Intn(len(leaves))]
		grant, _ := source.Grant(token)
		part, _ := grant.Region.Intersect(cell)
		holder := Holder{vnode.Name, vnode.Name, "disk-" + vnode.Name}
		outputs := []Grant{{part, holder}}
		for _, rest := range grant.Region.Subtract(part) {
			outputs = append(outputs, Grant{rest, grant.Holder})
		}
		c := Certificate{Cluster: genesis.Cluster, Operation: "join-" + vnode.Name, Previous: token, From: grant.Holder, Outputs: outputs}
		lean := ActivationRecord{VNode: vnode, Holder: holder, Op: Dot{holder.Storage, 1}, Proof: []Token{{c.Digest(), 0}}}
		full := lean
		full.Dependencies = source.Frontier()
		if err := source.Merge(TopologyDelta{Certificates: []Certificate{c}, Activations: []ActivationRecord{lean}}); err != nil {
			t.Fatalf("honest lean activation refused: %v", err)
		}
		facts = append(facts, historyFact{TopologyDelta{Certificates: []Certificate{c}}, ActivationRecord{}}, historyFact{TopologyDelta{Activations: []ActivationRecord{lean}}, full})
	}
	return root, genesis, facts
}

// deliver merges facts in random batches and order, rebuilding the replica
// from its own closure at random points, until nothing new is learned.
func deliver(t *testing.T, rng *rand.Rand, root tree.VNodeDescriptor, genesis Genesis, facts []TopologyDelta) *TopologyReplica {
	t.Helper()
	replica, _ := NewTopologyReplica(root, genesis)
	order := rng.Perm(len(facts))
	// A round can learn nothing when every batch couples a certificate with a
	// missing ancestor; stop only after several reshuffled rounds stay still.
	for round, still := 0, 0; round < 4*len(facts)+8 && still < 6; round++ {
		before := Hash(replica.DeltaSince(nil))
		for start := 0; start < len(order); {
			var batch TopologyDelta
			for k := 1 + rng.Intn(3); k > 0 && start < len(order); k, start = k-1, start+1 {
				f := facts[order[start]]
				batch.Certificates = append(batch.Certificates, f.Certificates...)
				batch.Activations = append(batch.Activations, f.Activations...)
			}
			// A batch with a certificate whose ancestor is missing is refused
			// atomically and retried later; nothing else may fail.
			if err := replica.Merge(batch); err != nil && !errors.Is(err, ErrDependency) {
				t.Fatalf("merge: %v", err)
			}
			if rng.Intn(10) == 0 {
				fresh, _ := NewTopologyReplica(root, genesis)
				if err := fresh.Merge(replica.DeltaSince(nil)); err != nil {
					t.Fatalf("rebuild from closure: %v", err)
				}
				if fresh.Digest() != replica.Digest() || Hash(fresh.Frontier()) != Hash(replica.Frontier()) {
					t.Fatal("rebuilt replica differs from the incremental one")
				}
				replica = fresh
			}
		}
		if Hash(replica.DeltaSince(nil)) == before {
			still++
		} else {
			still = 0
		}
		rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
	}
	return replica
}

// CRDT-2 with lean activations. The view, frontier and authority a replica
// ends with depend only on the facts, not on delivery order, batching or
// restarts, and equal the outcome of activations that carried a frontier.
func TestCRDT2_LeanActivationsConvergeInAnyOrder(t *testing.T) {
	for seed := int64(0); seed < 80; seed++ {
		rng := rand.New(rand.NewSource(seed))
		root, genesis, history := mixedHistory(t, rng, 4+rng.Intn(28))
		var lean, full, mixed []TopologyDelta
		for _, f := range history {
			lean = append(lean, f.delta)
			if len(f.delta.Activations) == 0 {
				full, mixed = append(full, f.delta), append(mixed, f.delta)
				continue
			}
			full = append(full, TopologyDelta{Activations: []ActivationRecord{f.full}})
			if rng.Intn(2) == 0 {
				mixed = append(mixed, f.delta)
			} else {
				mixed = append(mixed, TopologyDelta{Activations: []ActivationRecord{f.full}})
			}
		}
		reference := deliver(t, rng, root, genesis, full)
		for name, facts := range map[string][]TopologyDelta{"lean": lean, "mixed": mixed, "lean again": lean} {
			got := deliver(t, rng, root, genesis, facts)
			if got.Digest() != reference.Digest() || got.Current().Len() != reference.Current().Len() {
				t.Fatalf("seed %d %s: view %d vnodes, reference %d", seed, name, got.Current().Len(), reference.Current().Len())
			}
			if Hash(got.Frontier()) != Hash(reference.Frontier()) {
				t.Fatalf("seed %d %s: frontier differs", seed, name)
			}
			a, _ := got.Leaves(tree.Region{})
			b, _ := reference.Leaves(tree.Region{})
			if Hash(a) != Hash(b) {
				t.Fatalf("seed %d %s: authority differs", seed, name)
			}
		}
		if reference.Current().Len() != len(history)/2+1 {
			t.Fatalf("seed %d: %d of %d vnodes active", seed, reference.Current().Len(), len(history)/2+1)
		}
	}
}

// The empty context is a weaker check, not no check. A proof that misses the
// vnode's cell even against the root alone is still refused; one inside that
// cell but outside the real one is accepted. Routing then forwards along
// authority and Rebalance moves the cell: no write permission is involved.
func TestACT1_EmptyContextBoundary(t *testing.T) {
	root := vnode("D", 1)
	genesis := Genesis{Cluster: "test", Holder: Holder{"D", "d", "disk-d"}}
	k := vnode("K", 64)  // 0100 0000: XOR-closer to D than J is
	j := vnode("J", 128) // 1000 0000
	jh := Holder{"J", "j", "disk-j"}
	give := func(region tree.Region) Certificate {
		outputs := []Grant{{region, jh}}
		for _, rest := range (tree.Region{}).Subtract(region) {
			outputs = append(outputs, Grant{rest, genesis.Holder})
		}
		return Certificate{Cluster: "test", Operation: "give", Previous: genesis.Token(), From: genesis.Holder, Outputs: outputs}
	}
	// Bit 0 = 0 is D's side against J: outside J's least-context cell.
	outside := give(tree.Region{Mask: tree.ID{0x80}, Value: tree.ID{0x00}})
	r := replica(t, root, genesis)
	err := r.Merge(TopologyDelta{Certificates: []Certificate{outside}, Activations: []ActivationRecord{{VNode: j, Op: Dot{"disk-j", 1}, Holder: jh, Proof: []Token{{outside.Digest(), 0}}}}})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("proof outside the least-context cell: %v", err)
	}
	_ = k
	// 11xx xxxx lies in J's cell against D alone, whatever else is active.
	inside := give(tree.Region{Mask: tree.ID{0xc0}, Value: tree.ID{0xc0}})
	r = replica(t, root, genesis)
	merge(t, r, TopologyDelta{Certificates: []Certificate{inside}, Activations: []ActivationRecord{{VNode: j, Op: Dot{"disk-j", 1}, Holder: jh, Proof: []Token{{inside.Digest(), 0}}}}})
	if !r.Current().HasName("J") {
		t.Fatal("proof inside the least-context cell refused")
	}
}

// Fulfilled intents are dropped on every replica, whatever the order in
// which the intent and its activation arrive; pending intents are kept.
func TestFulfilledIntentsAreDropped(t *testing.T) {
	root := vnode("D", 1)
	genesis := Genesis{Cluster: "test", Holder: Holder{"D", "d", "disk-d"}}
	j, k := vnode("J", 128), vnode("K", 64)
	jh := Holder{"J", "j", "disk-j"}
	base := tree.NewView(0)
	_ = base.Add(root.Name, root.ID)
	intent := func(v tree.VNodeDescriptor) JoinIntent {
		plan := protocol.TopologyPlan{BaseDigest: base.Digest, Reason: protocol.ReasonRegionalAdd, Add: []tree.VNodeDescriptor{v}}
		return JoinIntent{Author: genesis.Holder, Dependencies: Frontier{}, Plan: plan}
	}
	next := base.Clone()
	_ = next.Add(j.Name, j.ID)
	cell, _ := tree.Cell(next, j.Name)
	outputs := []Grant{{cell, jh}}
	for _, rest := range (tree.Region{}).Subtract(cell) {
		outputs = append(outputs, Grant{rest, genesis.Holder})
	}
	c := Certificate{Cluster: "test", Operation: "join-j", Previous: genesis.Token(), From: genesis.Holder, Outputs: outputs}
	intents := TopologyDelta{Intents: []JoinIntent{intent(j), intent(k)}}
	activation := TopologyDelta{Certificates: []Certificate{c}, Activations: []ActivationRecord{{VNode: j, Op: Dot{"disk-j", 1}, Holder: jh, Proof: []Token{{c.Digest(), 0}}}}}

	first := replica(t, root, genesis)
	merge(t, first, intents)
	if got := len(first.DeltaSince(nil).Intents); got != 2 {
		t.Fatalf("%d pending intents, want 2", got)
	}
	merge(t, first, activation)
	second := replica(t, root, genesis)
	merge(t, second, activation)
	merge(t, second, intents)
	for name, r := range map[string]*TopologyReplica{"intent first": first, "activation first": second} {
		left := r.DeltaSince(nil).Intents
		if len(left) != 1 || left[0].Plan.Add[0].Name != "K" {
			t.Fatalf("%s: kept %v, want only K's intent", name, left)
		}
		before := Hash(r.DeltaSince(nil))
		merge(t, r, TopologyDelta{Intents: []JoinIntent{intent(j)}})
		if Hash(r.DeltaSince(nil)) != before {
			t.Fatalf("%s: a fulfilled intent was learned again", name)
		}
	}
	if Hash(first.DeltaSince(nil)) != Hash(second.DeltaSince(nil)) {
		t.Fatal("replicas disagree on the intents they keep")
	}
	rebuilt := replica(t, root, genesis)
	merge(t, rebuilt, first.DeltaSince(nil))
	if Hash(rebuilt.DeltaSince(nil)) != Hash(first.DeltaSince(nil)) {
		t.Fatal("rebuild changes the kept intents")
	}
}
