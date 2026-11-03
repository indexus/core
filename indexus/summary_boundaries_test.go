package indexus

import (
	"github.com/indexus/go-indexus-core/internal/mesh"
	"reflect"
	"testing"
)

// The oracle deliberately retains the original full scan: the optimization
// must preserve every version and zero contribution across topology changes.
func boundaryScan(n *Node, collection string, locations []string, parentOwner string) map[Key]mesh.Contribution {
	out := map[Key]mesh.Contribution{}
	view := n.mesh.currentView()
	for key, zone := range n.mesh.zones {
		if collection != "" && key.Collection != collection || !n.meshOwnsHere(key.Collection, key.Location) {
			continue
		}
		if len(locations) > 0 {
			found := false
			for _, location := range locations {
				if key.Location == location {
					found = true
				}
			}
			if !found {
				continue
			}
		} else if parentOwner != "" {
			parent := BASE64.Parent(key.Location)
			if parent == "" || view == nil {
				continue
			}
			z, err := NewZoneKey(key.Collection, parent)
			if err != nil {
				continue
			}
			if owner, _ := view.OwnerName(z.ID); owner != parentOwner {
				continue
			}
		}
		out[key] = zone.wire(key.Collection, key.Location)
	}
	return out
}

func TestSummaryBoundaryExportsMatchFullScan(t *testing.T) {
	n := &Node{settings: &Settings{name: "A"}, mesh: &meshRuntime{}}
	view := NewView(0)
	for i, name := range []string{"A", "B", "C"} {
		zone, err := NewZoneKey("demo", []string{"aa", "a", "b"}[i])
		if err != nil {
			t.Fatal(err)
		}
		if err := view.Add(name, zone.ID); err != nil {
			t.Fatal(err)
		}
	}
	n.mesh.topology.Store(&summaryTopology{view: view, local: true})
	add := func(start, end int) {
		for _, collection := range []string{"demo", "other"} {
			for i := start; i < end; i++ {
				location := string([]byte("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_")[i%64]) + string([]byte("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_")[(i/64)%64])
				z := n.mesh.ensureZone(collection, location)
				z.total = NewAbelian(i%5, []float64{float64(i)})
				z.revision = uint64(i + 1)
			}
		}
	}
	check := func() {
		t.Helper()
		for _, collection := range []string{"", "demo", "other"} {
			for _, parent := range []string{"", "A", "B", "C", "missing"} {
				want := boundaryScan(n, collection, nil, parent)
				got := map[Key]mesh.Contribution{}
				for _, c := range n.meshExportWire(collection, nil, parent) {
					got[Key{Collection: c.Collection, Location: c.Location}] = c
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("collection=%q parent=%q got %d want %d", collection, parent, len(got), len(want))
				}
			}
		}
		want := boundaryScan(n, "demo", []string{"00", "01", "zz"}, "B")
		got := map[Key]mesh.Contribution{}
		for _, c := range n.meshExportWire("demo", []string{"00", "01", "zz"}, "B") {
			got[Key{Collection: c.Collection, Location: c.Location}] = c
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatal("explicit location query changed")
		}
	}
	add(0, 2048)
	if len(boundaryScan(n, "", nil, "B"))+len(boundaryScan(n, "", nil, "C")) == 0 {
		t.Fatal("fixture must include remote boundaries")
	}
	check()
	add(2048, 4096)
	check() // new zones after the cache exists
	for _, z := range n.mesh.zones {
		z.total = NewAbelian(0, nil)
		z.revision++
	}
	check()
	next := view.Clone()
	if err := next.Add("D", FromSlice([]byte{240})); err != nil {
		t.Fatal(err)
	}
	n.mesh.topology.Store(&summaryTopology{view: next, local: true})
	check()
	n.mesh.topology.Store(&summaryTopology{view: next, local: false})
	check()
	n.mesh.topology.Store(&summaryTopology{view: next, local: true})
	check()
}

func BenchmarkSummaryRemoteBoundaryExport(b *testing.B) {
	n := &Node{settings: &Settings{name: "A"}, mesh: &meshRuntime{}}
	view := NewView(0)
	for i, name := range []string{"A", "B", "C"} {
		zone, _ := NewZoneKey("demo", []string{"aa", "a", "b"}[i])
		_ = view.Add(name, zone.ID)
	}
	n.mesh.topology.Store(&summaryTopology{view: view, local: true})
	alphabet := "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_"
	for i := 0; i < 65536; i++ {
		location := string([]byte{alphabet[i%64], alphabet[i/64%64], alphabet[i/4096%64]})
		n.mesh.ensureZone("demo", location)
	}
	for i := 0; i < 4096; i++ {
		n.mesh.ensureZone("demo", string([]byte{alphabet[i%64], alphabet[i/64%64]}))
	}
	for i := 0; i < 64; i++ {
		n.mesh.ensureZone("demo", string(alphabet[i]))
	}
	if len(n.meshExportWire("demo", nil, "B")) == 0 {
		b.Fatal("fixture requires remote exports")
	}

	b.Run("full-scan", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = boundaryScan(n, "demo", nil, "B")
		}
	})
	b.Run("indexed", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = n.meshExportWire("demo", nil, "B")
		}
	})
}
