package protocol

import "testing"

func TestTransitionCompilesAddPairwiseBottomUpAndRetire(t *testing.T) {
	a, err := DecodeName("A000000000000000")
	if err != nil {
		t.Fatal(err)
	}
	w, err := DecodeName("0W00000000000000")
	if err != nil {
		t.Fatal(err)
	}
	b, err := DecodeName("0X00000000000000")
	if err != nil {
		t.Fatal(err)
	}
	current, err := viewFromIDs([]VNodeID{a, w})
	if err != nil {
		t.Fatal(err)
	}

	collection := "0AABCDEFGH123456"
	parent, err := NewZoneKey(collection, "0")
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := NewZoneKey(collection, "0X")
	if err != nil {
		t.Fatal(err)
	}
	zones := []ZoneStats{
		{Zone: parent, Bytes: 100, WriteFast: 5},
		{Zone: leaf, Bytes: 100, WriteFast: 10},
	}
	authorities := map[Key]AuthorityHolder{
		parent.Key(): {VNode: w, Machine: "m2"},
		leaf.Key():   {VNode: w, Machine: "m2"},
	}
	desired := DesiredTopology{
		Region:     Prefix{},
		VNodes:     []VNodeID{a, b},
		Hosts:      map[VNodeID]MachineID{a: "m1", b: "m3"},
		BaseDigest: current.Digest,
		HotEpoch:   2,
	}
	plan, err := BuildTransition(current, map[VNodeID]MachineID{a: "m1", w: "m2"}, desired, zones, authorities)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Add) != 1 || plan.Add[0].VNode != b {
		t.Fatalf("expected B add, got %+v", plan.Add)
	}
	if len(plan.Retire) != 1 || plan.Retire[0].VNode != w {
		t.Fatalf("expected W retire, got %+v", plan.Retire)
	}
	if len(plan.Transfers) == 0 {
		t.Fatal("expected pairwise transfers")
	}
	pi, li := -1, -1
	for i, op := range plan.Transfers {
		if op.Zone.ID == parent.ID {
			pi = i
		}
		if op.Zone.ID == leaf.ID {
			li = i
		}
	}
	if pi >= 0 && li >= 0 && li > pi {
		t.Fatalf("parent scheduled before child")
	}
}

func TestRetireRequiresEmptyAuthoritySet(t *testing.T) {
	v := bitID(10)
	z := Key{Collection: "c", Location: "a"}
	a := map[Key]AuthorityHolder{z: {VNode: v, Machine: "m1"}}
	if CanRetire(v, a) {
		t.Fatal("vnode with authority must not retire")
	}
	delete(a, z)
	if !CanRetire(v, a) {
		t.Fatal("empty authority set should allow retire")
	}
}
