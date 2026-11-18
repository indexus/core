package indexus

import (
	"testing"

	"github.com/indexus/go-indexus-core/internal/tree"
)

func TestSpawnTags_PreserveValidatedDelta(t *testing.T) {
	t.Parallel()
	n := ownedNode(t)
	n.machine.WriteCap = 100
	for i := 0; i < 80; i++ {
		n.noteZoneWrite("Demo000000000000", "aa")
	}
	dec := n.evaluateScaleDecision()
	if dec.Kind != KindHotSplit && dec.Kind != KindRegionalAdd {
		t.Fatalf("kind=%v", dec.Kind)
	}
	vp, err := ValidatePlan(n.topologyView(), dec.Plan, mustZoneStats(t, n))
	if err != nil {
		t.Fatal(err)
	}
	comps, err := BuildActivationComponents(vp.Current, vp.Next, zoneKeysFromStats(mustZoneStats(t, n)))
	if err != nil {
		t.Fatal(err)
	}
	tags := SpawnTags(vp, comps, len(vp.Plan.Add)+1)
	if len(tags) != len(vp.Plan.Add) {
		t.Fatalf("tags=%d adds=%d", len(tags), len(vp.Plan.Add))
	}
	var add []VNodeDescriptor
	for _, tag := range tags {
		id, err := tree.DecodeName(tag)
		if err != nil {
			t.Fatal(err)
		}
		add = append(add, VNodeDescriptor{ID: id, Name: tag})
	}
	rebuilt, err := tree.Apply(vp.Current, tree.Delta{BaseDigest: vp.Current.Digest, Add: add})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt.Digest != vp.Next.Digest {
		t.Fatal("spawn tags rebuilt a different topology digest")
	}
}

func TestSpawnTags_PreserveForkCertificate(t *testing.T) {
	t.Parallel()
	n := ownedNode(t)
	n.machine.WriteCap = 100
	for i := 0; i < 80; i++ {
		n.noteZoneWrite("Demo000000000000", "aa")
	}
	dec := n.evaluateScaleDecision()
	if dec.Kind != KindHotSplit && dec.Kind != KindRegionalAdd {
		t.Fatalf("kind=%v", dec.Kind)
	}
	vp, err := ValidatePlan(n.topologyView(), dec.Plan, mustZoneStats(t, n))
	if err != nil {
		t.Fatal(err)
	}
	g := Guard(vp.Current, vp.Plan.Donor)
	for _, d := range vp.Plan.Add {
		lcp := tree.CommonPrefixLen(vp.Plan.Donor, d.ID)
		if vp.Plan.Reason == ReasonHotSplit && lcp < g {
			t.Fatalf("hot fork LCP=%d < g(D)=%d", lcp, g)
		}
	}
	comps, err := BuildActivationComponents(vp.Current, vp.Next, zoneKeysFromStats(mustZoneStats(t, n)))
	if err != nil {
		t.Fatal(err)
	}
	tags := SpawnTags(vp, comps, len(vp.Plan.Add)+1)
	seen := map[string]bool{}
	for _, tag := range tags {
		seen[tag] = true
	}
	for _, d := range vp.Plan.Add {
		if !seen[d.Name] {
			t.Fatalf("fork %s dropped by spawn tags", d.Name)
		}
	}
}

func FuzzSpawnTags_RoundTrip(f *testing.F) {
	f.Add([]byte{1, 0, 0}, []byte{2, 0, 0}, []byte{3, 0, 0})
	f.Fuzz(func(t *testing.T, db, ub, zb []byte) {
		d, u, z := FromSlice(db), FromSlice(ub), FromSlice(zb)
		if d.IsZero() || u.IsZero() || d == u {
			return
		}
		view := tree.NewView(1)
		if view.Add("D", d) != nil || view.Add("U", u) != nil {
			return
		}
		zones := []ZoneStats{{
			Zone:      tree.ZoneKey{Collection: "c", Location: "aa", ID: z},
			WriteFast: 40,
		}}
		plan, err := PlanHotSplit(HotInput{
			Donor: d, Current: view, WritePressure: 80, TargetWrite: 10, Zones: zones,
		})
		if err != nil || len(plan.Add) == 0 {
			return
		}
		vp, err := ValidatePlan(view, plan, zones)
		if err != nil {
			t.Fatal(err)
		}
		keys := []tree.ZoneKey{zones[0].Zone}
		comps, err := BuildActivationComponents(vp.Current, vp.Next, keys)
		if err != nil {
			t.Fatal(err)
		}
		tags := SpawnTags(vp, comps, len(plan.Add)+2)
		var add []VNodeDescriptor
		got := map[ID]bool{}
		for _, tag := range tags {
			id, err := tree.DecodeName(tag)
			if err != nil {
				t.Fatal(err)
			}
			add = append(add, VNodeDescriptor{ID: id, Name: tag})
			got[id] = true
		}
		for _, desc := range vp.Plan.Add {
			if !got[desc.ID] {
				t.Fatal("spawn tags missing a validated vnode")
			}
		}
		if len(got) > len(vp.Plan.Add) {
			t.Fatal("spawn tags invented an extra vnode")
		}
		rebuilt, err := tree.Apply(vp.Current, tree.Delta{BaseDigest: vp.Current.Digest, Add: add})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt.Digest != vp.Next.Digest {
			t.Fatal("tag round-trip digest mismatch")
		}
	})
}

func TestAutoscale_NoDoublePlanner(t *testing.T) {
	t.Parallel()
	n := ownedNode(t)
	n.machine.WriteCap = 100
	for i := 0; i < 80; i++ {
		n.noteZoneWrite("Demo000000000000", "aa")
	}
	dec := n.evaluateScaleDecision()
	if dec.Kind != KindHotSplit && dec.Kind != KindRegionalAdd {
		t.Fatalf("kind=%v", dec.Kind)
	}
	tags := n.preferNearsForLoadSplit(4, n.Name())
	if len(tags) == 0 {
		t.Fatal("topology plan must yield spawn tags, not a legacy empty fallback")
	}
	for _, tag := range tags {
		found := false
		for _, d := range dec.Plan.Add {
			if d.Name == tag {
				found = true
			}
		}
		if !found {
			t.Fatalf("tag %s is not in the validated plan (legacy load-split leaked)", tag)
		}
	}
}

func TestPLAN2_NoPlanDoesNotSpawnSplit(t *testing.T) {
	t.Parallel()
	n := ownedNode(t)
	dec := n.evaluateScaleDecision()
	if dec.Kind != KindNone {
		t.Fatal("no write cap: topology planner must stay quiet")
	}
	got := n.preferNearsForLoadSplit(1, n.Name())
	if len(got) != 0 {
		t.Fatalf("no validated plan must not spawn, got %v", got)
	}
}
