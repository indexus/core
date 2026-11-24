package causal

import (
	"github.com/indexus/go-indexus-core/internal/tree"
	"testing"
)

func TestAuthorityDotContextKeepsHoles(t *testing.T) {
	var c DotContext
	c.Observe(Dot{"a", 3})
	c.Observe(Dot{"a", 1})
	if c.Clock["a"] != 1 || c.Contains(Dot{"a", 2}) {
		t.Fatal("acknowledged a hole")
	}
	c.Observe(Dot{"a", 2})
	if c.Clock["a"] != 3 || len(c.Cloud) != 0 {
		t.Fatal("did not close cloud")
	}
}
func TestAuthorityCheckpointRoundTripsAndRejectsReplayedHistory(t *testing.T) {
	a := Holder{"A", "A", "disk-A"}
	b := Holder{"B", "B", "disk-B"}
	g := Genesis{"checkpoint", a}
	authority, err := NewAuthority(g)
	if err != nil {
		t.Fatal(err)
	}
	token := g.Token()
	holder := a
	counts := map[string]uint64{}
	var oldest Certificate
	for i := 0; i < 100; i++ {
		next := b
		if holder == b {
			next = a
		}
		counts[holder.Storage]++
		c := Certificate{Op: Dot{holder.Storage, counts[holder.Storage]}, Cluster: g.Cluster, Operation: string(rune(i + 1)), Previous: token, From: holder, Outputs: []Grant{{Holder: next}}}
		if i == 0 {
			oldest = c
		}
		if err := authority.Add(c); err != nil {
			t.Fatal(err)
		}
		token = Token{c.Digest(), 0}
		holder = next
		if err := authority.compact(); err != nil {
			t.Fatal(err)
		}
		cp := authority.checkpoint()
		fresh, err := NewAuthority(g)
		if err != nil {
			t.Fatal(err)
		}
		if err := fresh.mergeCheckpoint(cp); err != nil {
			t.Fatal(err)
		}
		if err := fresh.Add(oldest); err != nil {
			t.Fatal(err)
		}
		leaves, _ := fresh.Leaves(tree.Region{})
		if len(leaves) != 1 || leaves[0] != token || len(fresh.Certificates) != 0 {
			t.Fatal("history replay resurrected a token")
		}
		if len(cp.Grants) != 1 || len(cp.Context.Cloud) != 0 || len(cp.Context.Clock) > 2 {
			t.Fatal("checkpoint grew with history")
		}
		authority = fresh
	}
}
func TestAuthorityCheckpointMergesConcurrentDisjointChanges(t *testing.T) {
	a := Holder{"A", "A", "disk-A"}
	b := Holder{"B", "B", "disk-B"}
	c := Holder{"C", "C", "disk-C"}
	g := Genesis{"checkpoint", a}
	root, _ := NewAuthority(g)
	left := tree.Region{Mask: tree.ID{128}, Value: tree.ID{0}}
	right := tree.Region{Mask: tree.ID{128}, Value: tree.ID{128}}
	first := Certificate{Op: Dot{a.Storage, 1}, Cluster: g.Cluster, Operation: "split", Previous: g.Token(), From: a, Outputs: []Grant{{left, a}, {right, b}}}
	if err := root.Add(first); err != nil {
		t.Fatal(err)
	}
	x, y := root.clone(), root.clone()
	cx := Certificate{Op: Dot{a.Storage, 2}, Cluster: g.Cluster, Operation: "left", Previous: Token{first.Digest(), 0}, From: a, Outputs: []Grant{{left, c}}}
	cy := Certificate{Op: Dot{b.Storage, 1}, Cluster: g.Cluster, Operation: "right", Previous: Token{first.Digest(), 1}, From: b, Outputs: []Grant{{right, c}}}
	if err := x.Add(cx); err != nil {
		t.Fatal(err)
	}
	if err := y.Add(cy); err != nil {
		t.Fatal(err)
	}
	if err := x.compact(); err != nil {
		t.Fatal(err)
	}
	if err := y.compact(); err != nil {
		t.Fatal(err)
	}
	xp, yp := x.checkpoint(), y.checkpoint()
	if err := x.mergeCheckpoint(yp); err != nil {
		t.Fatal(err)
	}
	if err := y.mergeCheckpoint(xp); err != nil {
		t.Fatal(err)
	}
	if Hash(x.checkpoint()) != Hash(y.checkpoint()) {
		t.Fatal("frontiers did not converge")
	}
	if err := x.mergeCheckpoint(root.checkpoint()); err != nil {
		t.Fatal(err)
	}
	if Hash(x.checkpoint()) != Hash(y.checkpoint()) {
		t.Fatal("old checkpoint revived consumed children")
	}
}
func TestTopologyCheckpointRetainsValidatedMembershipWithoutAncestors(t *testing.T) {
	a := Holder{"A", "A", "disk-A"}
	b := Holder{"B", "B", "disk-B"}
	g := Genesis{"checkpoint", a}
	root := tree.VNodeDescriptor{Name: "A", ID: tree.ID{1}}
	r, _ := NewTopologyReplica(root, g)
	first := Certificate{Op: Dot{a.Storage, 1}, Cluster: g.Cluster, Operation: "out", Previous: g.Token(), From: a, Outputs: []Grant{{Holder: b}}}
	activation := ActivationRecord{VNode: tree.VNodeDescriptor{Name: "B", ID: tree.ID{128}}, Holder: b, Op: Dot{b.Storage, 1}, Proof: []Token{{first.Digest(), 0}}}
	if err := r.Merge(TopologyDelta{Certificates: []Certificate{first}, Activations: []ActivationRecord{activation}}); err != nil {
		t.Fatal(err)
	}
	back := Certificate{Op: Dot{b.Storage, 1}, Cluster: g.Cluster, Operation: "back", Previous: Token{first.Digest(), 0}, From: b, Outputs: []Grant{{Holder: a}}}
	if err := r.Merge(TopologyDelta{Certificates: []Certificate{back}}); err != nil {
		t.Fatal(err)
	}
	if err := r.Compact(); err != nil {
		t.Fatal(err)
	}
	d := r.DeltaSince(nil)
	if d.Checkpoint == nil || len(d.Certificates) != 0 {
		t.Fatal("did not discard ancestors")
	}
	fresh, _ := NewTopologyReplica(root, g)
	if err := fresh.Merge(d); err != nil {
		t.Fatal(err)
	}
	if !fresh.Current().HasName("B") {
		t.Fatal("checkpoint lost membership admission")
	}
}

func TestAuthorityDotContextCompactsFutureIntervalsWithoutSkippingHole(t *testing.T) {
	var c DotContext
	for n := uint64(2); n <= 10000; n++ {
		c.Observe(Dot{"actor", n})
	}
	if c.Clock["actor"] != 0 || len(c.Cloud) != 1 || c.Contains(Dot{"actor", 1}) {
		t.Fatal("future history is not a compact interval with a hole")
	}
	c.Observe(Dot{"actor", 1})
	if c.Clock["actor"] != 10000 || len(c.Cloud) != 0 {
		t.Fatal("hole did not close")
	}
}

func TestCoalescingConsumesBothInputsBeforeFutureTransfer(t *testing.T) {
	a := Holder{"A", "A", "disk-A"}
	b := Holder{"B", "B", "disk-B"}
	g := Genesis{"checkpoint", a}
	r, _ := NewTopologyReplica(tree.VNodeDescriptor{Name: "A", ID: tree.ID{1}}, g)
	left := tree.Region{Mask: tree.ID{128}}
	right := tree.Region{Mask: tree.ID{128}, Value: tree.ID{128}}
	split := Certificate{Op: Dot{a.Storage, 1}, Cluster: g.Cluster, Operation: "split", Previous: g.Token(), From: a, Outputs: []Grant{{left, a}, {right, a}}}
	if e := r.Merge(TopologyDelta{Certificates: []Certificate{split}}); e != nil {
		t.Fatal(e)
	}
	seq := uint64(1)
	inputs := []Token{{split.Digest(), 0}, {split.Digest(), 1}}
	installed, e := r.CoalesceInstalled(a, inputs, &seq)
	if e != nil || len(installed) != 1 {
		t.Fatalf("coalesce: %v", e)
	}
	for _, token := range inputs {
		if r.authority.IsLive(token) {
			t.Fatal("coalesce left an input writable")
		}
	}
	c := r.authority.Certificates[installed[0].Certificate]
	if len(c.Additional) != 1 {
		t.Fatal("coalesce did not consume two tokens")
	}
	move := Certificate{Op: Dot{a.Storage, 3}, Cluster: g.Cluster, Operation: "move", Previous: installed[0], From: a, Outputs: []Grant{{Holder: b}}}
	if e := r.Merge(TopologyDelta{Certificates: []Certificate{move}}); e != nil {
		t.Fatal(e)
	}
	if e := r.Compact(); e != nil {
		t.Fatal(e)
	}
	if e := r.Merge(TopologyDelta{Certificates: []Certificate{split, c}}); e != nil {
		t.Fatal(e)
	}
	holder, _, e := r.HolderOf(tree.ID{5})
	if e != nil || holder != b {
		t.Fatal("old children returned after replay")
	}
}

// Old point flips retained on a replica must not become effective when the
// geometric right returns to the same holder under a different parent token.
func TestCheckpointDoesNotReviveOldZoneFlipOnRoundTrip(t *testing.T) {
	a := Holder{"A", "a", "disk-a"}
	b := Holder{"B", "b", "disk-b"}
	g := Genesis{"checkpoint", a}
	old, _ := NewAuthority(g)
	zone, err := tree.NewZoneKey("Demo000000000000", "aa")
	if err != nil {
		t.Fatal(err)
	}
	z := ZoneTransfer{Parent: g.Token(), Operation: "first", Zone: zone, From: a, To: b, DataDigest: Hash("frozen data")}
	if err := old.AddZoneTransfer(z); err != nil {
		t.Fatal(err)
	}
	latest := old.clone()
	c := Certificate{Op: Dot{a.Storage, 1}, Cluster: g.Cluster, Operation: "first", Previous: g.Token(), From: a, Outputs: []Grant{{Holder: b}}}
	if err := latest.Add(c); err != nil {
		t.Fatal(err)
	}
	back := Certificate{Op: Dot{b.Storage, 1}, Cluster: g.Cluster, Operation: "back", Previous: Token{c.Digest(), 0}, From: b, Outputs: []Grant{{Holder: a}}}
	if err := latest.Add(back); err != nil {
		t.Fatal(err)
	}
	if err := latest.compact(); err != nil {
		t.Fatal(err)
	}
	if err := old.mergeCheckpoint(latest.checkpoint()); err != nil {
		t.Fatal(err)
	}
	h, _, err := old.HolderOfZone(zone)
	if err != nil || h != a || len(old.ZoneHoldersIn(tree.Region{})) != 0 {
		t.Fatalf("stale point override revived: %v %v", h, err)
	}
	index, err := newHolderIndex(old)
	if err != nil {
		t.Fatal(err)
	}
	h, _, err = index.holderOf(zone.ID, zone.Collection, zone.Location)
	if err != nil || h != a {
		t.Fatalf("indexed stale override: %v %v", h, err)
	}
}
