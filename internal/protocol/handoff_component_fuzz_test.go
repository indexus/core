package protocol

import (
	"testing"
)

func FuzzACT2_IndependentComponentActivation(f *testing.F) {
	l1, _ := NewZoneKey(demoCol, "aa")
	l3, _ := NewZoneKey(demoCol, "ba")
	d, _ := DecodeName("0123456789ABCDEF")
	f.Add(d.Bytes(), l1.ID.Bytes(), l3.ID.Bytes(), l1.ID.Bytes(), l3.ID.Bytes())
	f.Fuzz(func(t *testing.T, donor, a, b, za, zb []byte) {
		da, ja, jb := FromSlice(donor), FromSlice(a), FromSlice(b)
		if da.IsZero() || ja.IsZero() || jb.IsZero() || da == ja || da == jb || ja == jb {
			return
		}
		old := NewView(1)
		if err := old.Add("D", da); err != nil {
			return
		}
		neu, err := Extend(old, VNodeDescriptor{ID: ja, Name: "J1"}, VNodeDescriptor{ID: jb, Name: "J2"})
		if err != nil {
			return
		}
		zones := []ZoneKey{
			{Collection: demoCol, Location: "aa", ID: FromSlice(za)},
			{Collection: demoCol, Location: "ba", ID: FromSlice(zb)},
		}
		if zones[0].ID == zones[1].ID {
			zones = zones[:1]
		}
		comps, err := BuildActivationComponents(old, neu, zones)
		if err != nil {
			t.Fatal(err)
		}
		plan := map[ID]struct{}{}
		for _, z := range changedBy(old, neu, zones) {
			plan[z.ID] = struct{}{}
		}
		seen := map[ID]struct{}{}
		for _, c := range comps {
			for _, z := range changedBy(old, c.NewView, zones) {
				if _, ok := seen[z.ID]; ok {
					t.Fatalf("zone in two components")
				}
				seen[z.ID] = struct{}{}
				if c.NewView.Owner(z.ID) != neu.Owner(z.ID) {
					t.Fatal("component left the validated owner")
				}
			}
		}
		if len(seen) != len(plan) {
			t.Fatalf("covered %d want %d", len(seen), len(plan))
		}
	})
}

func FuzzActivationComponents_NoUnpreparedOwnershipChange(f *testing.F) {
	l1, _ := NewZoneKey(demoCol, "aa")
	l3, _ := NewZoneKey(demoCol, "ba")
	d, _ := DecodeName("0123456789ABCDEF")
	f.Add(d.Bytes(), l1.ID.Bytes(), l3.ID.Bytes(), l1.ID.Bytes(), l3.ID.Bytes())
	f.Add(d.Bytes(), flipLow(l1.ID).Bytes(), l1.ID.Bytes(), l1.ID.Bytes(), l3.ID.Bytes())

	f.Fuzz(func(t *testing.T, donor, a, b, za, zb []byte) {
		da, ja, jb := FromSlice(donor), FromSlice(a), FromSlice(b)
		if da.IsZero() || ja.IsZero() || jb.IsZero() {
			return
		}
		if da == ja || da == jb || ja == jb {
			return
		}
		old := NewView(1)
		if err := old.Add("D", da); err != nil {
			return
		}
		neu, err := Extend(old,
			VNodeDescriptor{ID: ja, Name: "J1"},
			VNodeDescriptor{ID: jb, Name: "J2"},
		)
		if err != nil {
			return
		}
		z1 := FromSlice(za)
		z2 := FromSlice(zb)
		zones := []ZoneKey{
			{Collection: demoCol, Location: "aa", ID: z1},
			{Collection: demoCol, Location: "ba", ID: z2},
		}
		if z1 == z2 {
			zones = zones[:1]
		}
		comps, err := BuildActivationComponents(old, neu, zones)
		if err != nil {
			t.Fatal(err)
		}
		seen := map[string]bool{}
		for _, c := range comps {
			for _, d := range c.Delta.Add {
				if seen[d.Name] {
					t.Fatalf("vnode %s in two components", d.Name)
				}
				seen[d.Name] = true
			}
			for _, z := range zones {
				got := c.NewView.Owner(z.ID)
				if got == old.Owner(z.ID) {
					continue
				}
				if got != neu.Owner(z.ID) {
					t.Fatalf("activating %s assigns zone %s to %v, full view wants %v", c.ID, z.Location, got, neu.Owner(z.ID))
				}
				m, ok := c.Moves[z.Key()]
				if !ok {
					t.Fatalf("component %s changed owner of %s without a Move", c.ID, z.Location)
				}
				if m.Ready() {
					t.Fatal("new Move must not start READY")
				}
			}
			if stolen := c.StolenIfActivated(zones); len(stolen) != len(changedBy(old, c.NewView, zones)) {
				t.Fatalf("stolen=%d changed=%d", len(stolen), len(changedBy(old, c.NewView, zones)))
			}
			if err := c.CanCommit(); err == nil && len(c.Moves) > 0 {
				t.Fatal("commit before READY")
			}
			for _, m := range c.Moves {
				if err := m.OpenMirrorThenSnapshot(1); err != nil {
					t.Fatal(err)
				}
				if err := m.Pipeline.Converge(); err != nil {
					t.Fatal(err)
				}
				if err := m.Pipeline.Freeze(1); err != nil {
					t.Fatal(err)
				}
				if err := m.Pipeline.ReceiverAck(1); err != nil {
					t.Fatal(err)
				}
			}
			if stolen := c.StolenIfActivated(zones); len(stolen) != 0 {
				t.Fatalf("READY component still steals %s", stolen[0].Location)
			}
			if err := c.CanCommit(); err != nil {
				t.Fatal(err)
			}
		}
	})
}

func changedBy(old, proposed *View, zones []ZoneKey) []ZoneKey {
	var out []ZoneKey
	for _, z := range zones {
		if old.Owner(z.ID) != proposed.Owner(z.ID) {
			out = append(out, z)
		}
	}
	return out
}
