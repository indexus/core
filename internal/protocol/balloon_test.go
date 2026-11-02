package protocol

import "testing"

func TestBalloonReducesColdVNodesDeterministically(t *testing.T) {
	a, err := DecodeName("A000000000000000")
	if err != nil {
		t.Fatal(err)
	}
	b, err := DecodeName("0W00000000000000")
	if err != nil {
		t.Fatal(err)
	}
	c, err := DecodeName("W000000000000000")
	if err != nil {
		t.Fatal(err)
	}
	view, err := viewFromIDs([]VNodeID{a, b, c})
	if err != nil {
		t.Fatal(err)
	}

	collection := "0AABCDEFGH123456"
	locs := []string{"00", "0W", "W0", "WX"}
	zones := make([]ZoneStats, 0, len(locs))
	auth := make(map[Key]AuthorityHolder)
	for _, loc := range locs {
		z, err := NewZoneKey(collection, loc)
		if err != nil {
			t.Fatal(err)
		}
		zones = append(zones, ZoneStats{Zone: z, Bytes: 100, WriteFast: 5})
		v := view.Owner(z.ID)
		host := MachineID("m1")
		if v == b {
			host = "m2"
		} else if v == c {
			host = "m3"
		}
		auth[z.Key()] = AuthorityHolder{VNode: v, Machine: host}
	}

	s := BalloonSnapshot{
		Region:      Prefix{},
		View:        view,
		Zones:       zones,
		Authorities: auth,
		Hosts:       map[VNodeID]MachineID{a: "m1", b: "m2", c: "m3"},
		Offers: []ResourceOffer{
			{MachineID: "m1", AvailableDisk: 10_000, AvailableWrite: 1_000},
			{MachineID: "m2", AvailableDisk: 10_000, AvailableWrite: 1_000},
			{MachineID: "m3", AvailableDisk: 10_000, AvailableWrite: 1_000},
		},
		MemberDigest: view.Digest,
		HotEpoch:     7,
	}
	cfg := BalloonConfig{TargetBytes: 1_000, TargetWrites: 100, HardBytes: 2_000, HardWrites: 200}

	first, err := PlanBalloon(s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	second, err := PlanBalloon(s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.VNodes) >= view.Len() {
		t.Fatalf("balloon did not reduce vnodes: %d", len(first.VNodes))
	}
	if !sameVNodeSet(first.VNodes, second.VNodes) || !sameHosts(first.Hosts, second.Hosts, first.VNodes) {
		t.Fatalf("balloon is not deterministic")
	}

	topo, err := CompileBalloonPlan(view, first)
	if err != nil {
		t.Fatal(err)
	}
	if topo.Reason != ReasonColdBalloon {
		t.Fatalf("reason %v", topo.Reason)
	}
	if len(topo.Remove) == 0 {
		t.Fatal("expected REMOVE for compacted vnodes")
	}
	validated, err := ValidatePlan(view, topo, zones)
	if err != nil {
		t.Fatal(err)
	}
	if validated.Next.Len() != len(first.VNodes) {
		t.Fatalf("next=%d desired=%d", validated.Next.Len(), len(first.VNodes))
	}
}

func TestBalloonNoSideEffectsOnView(t *testing.T) {
	view := mustView(t, VNodeDescriptor{ID: bitID(95), Name: "D"})
	before := view.Digest
	_, err := PlanBalloon(BalloonSnapshot{
		View:         view,
		MemberDigest: view.Digest,
		Offers:       []ResourceOffer{{MachineID: "m1", AvailableDisk: 1_000, AvailableWrite: 100}},
		Hosts:        map[VNodeID]MachineID{bitID(95): "m1"},
	}, BalloonConfig{TargetBytes: 100, TargetWrites: 10})
	if err != nil && err != ErrNoBetterConfiguration {
		t.Fatal(err)
	}
	if view.Digest != before || view.Len() != 1 {
		t.Fatal("balloon mutated the view")
	}
}
