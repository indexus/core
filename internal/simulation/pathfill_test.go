package mockup

import (
	"testing"
	"time"

	indexus "github.com/indexus/go-indexus-core/indexus"

	"github.com/indexus/go-indexus-core/internal/testoracle"
)

func TestQueueBackpressureOnNode(t *testing.T) {
	ResetNetwork()
	name, err := indexus.BASE64.RandomName()
	if err != nil {
		t.Fatal(err)
	}
	settings, err := indexus.NewSettings(name, 21100, time.Second, 64)
	if err != nil {
		t.Fatal(err)
	}
	settings.SetAdvertise("127.0.0.1")
	n, err := indexus.NewNode(settings, NewContact, nil)
	if err != nil {
		t.Fatal(err)
	}

	mk := func(id string) *indexus.Item {
		return &indexus.Item{Collection: "demo", Location: "aa", Id: id, Metrics: []float64{1}}
	}
	if err := n.New(mk("a"), indexus.BASE64.Root(), nil); err != nil {
		t.Fatal(err)
	}
	if err := n.New(mk("b"), indexus.BASE64.Root(), nil); err != nil {
		t.Fatal(err)
	}
	if err := n.New(mk("c"), indexus.BASE64.Root(), nil); err == nil {
		t.Fatal("expected queue full error")
	}
}

func TestPathFillFromOwnerNeighbor(t *testing.T) {
	ResetNetwork()

	n1 := newConvergenceNode(t, 8)
	n2 := newConvergenceNode(t, 8, n1)

	converge(t, []*indexus.Node{n1, n2}, 4, 2, 20)

	collection, err := indexus.BASE64.RandomName()
	if err != nil {
		t.Fatal(err)
	}
	loc := "aa"
	item := &indexus.Item{
		Collection: collection,
		Location:   loc,
		Id:         "x1",
		Metrics:    []float64{1, 2, 3, 4, 5},
	}
	if err := n1.New(item, indexus.BASE64.Root(), nil); err != nil {
		t.Fatal(err)
	}
	converge(t, []*indexus.Node{n1, n2}, 2, 2, 15)

	if got := totalCount(t, []*indexus.Node{n1, n2}); got != 1 {
		t.Fatalf("stored items = %d, want 1", got)
	}

	// The aggregate root and the leaf record are different XOR keys. Select
	// the root owner independently, never infer it from leaf data placement.
	rootID, err := indexus.ZoneID(collection, "@")
	if err != nil {
		t.Fatal(err)
	}
	owner, other := n1, n2
	if testoracle.XORCompare(rootID, [12]byte(n1.ID()), [12]byte(n2.ID())) > 0 {
		owner, other = n2, n1
	}
	if _, uncached, err := other.Get(collection, "@", false, nil, false); err != nil || uncached != nil {
		t.Fatalf("edge must initially be uncached: err=%v set=%v", err, uncached != nil)
	}

	_, ownedSet, err := owner.Get(collection, "@", false, nil, false)
	if err != nil || ownedSet == nil {
		t.Fatalf("owner must serve locally: err=%v set=%v", err, ownedSet != nil)
	}

	_, filled, err := other.Get(collection, "@", true, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if filled == nil {
		t.Fatal("non-owner should path-fill from owner neighbor")
	}

	_, cached, err := other.Get(collection, "@", false, nil, false)
	if err != nil || cached == nil {
		t.Fatalf("expected cache hit on edge after path-fill: err=%v set=%v", err, cached != nil)
	}
}
