package indexus

import (
	"math/rand"
	"reflect"
	"sort"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
)

func TestSummaryChildrenMatchMapOracleThroughReorderedVersions(t *testing.T) {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	rng := rand.New(rand.NewSource(7631))
	zone := new(summaryZone)
	reference := map[string]summaryContribution{}
	for step := 0; step < 2000; step++ {
		name := "a" + string(alphabet[rng.Intn(len(alphabet))])
		incoming := summaryContribution{epoch: uint64(rng.Intn(3)), generation: uint64(rng.Intn(4)), revision: uint64(rng.Intn(8)), holder: causal.Holder{VNode: string(alphabet[rng.Intn(3)])}, value: NewAbelian(rng.Intn(10), []float64{float64(rng.Intn(100)), float64(rng.Intn(100))})}
		old, exists := reference[name]
		newer := !exists || old.holder != incoming.holder || incoming.epoch > old.epoch || incoming.epoch == old.epoch && (incoming.generation > old.generation || incoming.generation == old.generation && incoming.revision > old.revision)
		if got := acceptChild(zone, name, incoming); got != newer {
			t.Fatalf("step %d: accepted=%v want=%v", step, got, newer)
		}
		if newer {
			reference[name] = incoming
		}
		names := make([]string, 0, len(reference))
		for name := range reference {
			names = append(names, name)
		}
		sort.Strings(names)
		expected := NewAbelian(0, nil)
		if len(zone.children) != len(names) {
			t.Fatalf("step %d: lost or repeated child", step)
		}
		for i, name := range names {
			child := zone.children[i]
			if child.name != name || !reflect.DeepEqual(child.contribution, reference[name]) {
				t.Fatalf("step %d: child %q differs from map oracle", step, name)
			}
			expected.Sum(reference[name].value)
		}
		zone.recompute()
		if !zone.total.IsEqual(expected) {
			t.Fatalf("step %d: aggregate differs from sorted map oracle", step)
		}
	}
	if len(zone.children) != 64 {
		t.Fatalf("only exercised %d children", len(zone.children))
	}
}
