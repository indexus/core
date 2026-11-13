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

func changedBy(old, proposed *View, zones []ZoneKey) []ZoneKey {
	var out []ZoneKey
	for _, z := range zones {
		if old.Owner(z.ID) != proposed.Owner(z.ID) {
			out = append(out, z)
		}
	}
	return out
}
