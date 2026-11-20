package summary

import (
	"fmt"
	"math/rand"
	"reflect"
	"testing"

	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// A flush reads zone totals through zoneSums, one read of a parent's
// children for all its siblings: every total must be the one the store
// gives, whether its parent was read before or not.
func TestZoneSumsMatchTheStore(t *testing.T) {
	peers := peerTransport{}
	node := describedService(t, "node", peers)
	peers[node.Self.Host] = node
	initCluster(t, node)
	tr := New(node, 1, Hooks{})
	const collection, alphabet = "Collection000000", "abAB"
	rng := rand.New(rand.NewSource(3))
	location := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = alphabet[rng.Intn(len(alphabet))]
		}
		return string(b)
	}
	for i := range 400 {
		r := storage.Record{Collection: collection, Location: location(2 + rng.Intn(3)), ID: fmt.Sprint("r", i), Metrics: []float64{float64(i % 7)}}
		if _, _, _, err := node.Store.ApplyRecord(r.ID, r); err != nil {
			t.Fatal(err)
		}
	}
	sums := zoneSums{}
	for range 300 {
		at := location(1 + rng.Intn(4))
		got, err := tr.zoneTotal(sums, collection, at)
		if err != nil {
			t.Fatal(err)
		}
		want, err := node.Store.ZoneTotal(collection, at)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("total of %q through sums: %+v, store: %+v", at, got, want)
		}
	}
	if len(sums) == 0 {
		t.Fatal("no parent read through sums")
	}
	root, err := tr.zoneTotal(sums, collection, tree.BASE64.Root())
	if err != nil || root.Count != 400 {
		t.Fatalf("root total %+v, %v; want 400 records", root, err)
	}
}
