package indexus

import (
	"fmt"
	"math"
	"math/big"
	"math/rand"
	"strings"
	"testing"

	"github.com/indexus/go-indexus-core/internal/tree"
)

// The oracle is only the current flat record set. It deliberately has no
// hierarchy, ownership, handoff or second implementation of projection.add.
func assertReadProjectionRecords(t *testing.T, records map[string][]float64, p *readProjection) {
	t.Helper()
	if len(p.leaves) != len(records) {
		t.Fatalf("leaf index=%d records=%d", len(p.leaves), len(records))
	}
	seen := make(map[string]bool, len(records))
	for prefix, set := range p.sets {
		children := set.List()
		count := 0
		for key, value := range children {
			if location, _, leaf := strings.Cut(key, ":"); leaf {
				metrics, exists := records[key]
				if !exists || seen[key] || p.leaves[key] != prefix {
					t.Fatalf("invalid or duplicate leaf %q at %q", key, prefix)
				}
				if prefix != p.base.Root() && !strings.HasPrefix(location, prefix) {
					t.Fatalf("leaf %q lies outside %q", key, prefix)
				}
				if !value.IsEqual(NewAbelian(1, metrics)) {
					t.Fatalf("leaf %q differs from source record", key)
				}
				seen[key] = true
			} else {
				child := p.sets[key]
				if key == prefix || child == nil || !value.IsEqual(child.Abelian()) {
					t.Fatalf("invalid aggregate edge %q -> %q", prefix, key)
				}
			}
			count += value.Count()
		}
		if set.Count() != count {
			t.Fatalf("prefix %q count=%d children=%d", prefix, set.Count(), count)
		}
	}
	if len(seen) != len(records) {
		t.Fatalf("visible leaves=%d records=%d", len(seen), len(records))
	}
	root := p.result(p.base.Root()).Abelian()
	if root.Count() != len(records) {
		t.Fatalf("root count=%d records=%d", root.Count(), len(records))
	}
	// Sum binary float inputs exactly using rationals, independently of the
	// production compensated sums, then round once at the assertion boundary.
	for column, actual := range root.Metrics() {
		exact := new(big.Rat)
		for _, metrics := range records {
			if column < len(metrics) {
				exact.Add(exact, new(big.Rat).SetFloat64(metrics[column]))
			}
		}
		expected, _ := exact.Float64()
		if actual != expected {
			t.Fatalf("root metric[%d]=%g expected exact rounded sum %g", column, actual, expected)
		}
	}
}

func TestReadProjectionRecordsThroughShrinkAndReplacement(t *testing.T) {
	for _, tc := range []struct {
		name     string
		base     tree.Encoder
		alphabet string
	}{
		{"base4", tree.BASE4, "0123"}, {"base64", BASE64, "0123abcd"}, {"binary", fakeBase{length: 2}, "ab"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			records := map[string][]float64{}
			p := newReadProjection(tc.base.Root(), tc.base)
			insert := func(location, id string, metrics []float64) {
				records[location+":"+id] = metrics
				p.add(location, id, metrics)
				assertReadProjectionRecords(t, records, p)
			}
			insert(tc.base.Root(), "root", []float64{7})
			rng := rand.New(rand.NewSource(193))
			locations := make([]string, 360)
			for i := range locations {
				length := 1 + rng.Intn(8)
				for j := 0; j < length; j++ {
					locations[i] += string(tc.alphabet[rng.Intn(len(tc.alphabet))])
				}
				insert(locations[i], fmt.Sprint(i), []float64{float64(i%19 - 9), float64(i%5) / 8})
			}
			for i, location := range locations {
				insert(location, fmt.Sprint(i), []float64{float64(i%19 - 9), float64(i%5) / 8})
				insert(location, fmt.Sprint(i), []float64{float64(-i), 0, float64(i % 7)})
			}
			insert(tc.base.Root(), "root", []float64{9, -2})
		})
	}
}

func TestReadProjectionPreservesAdversarialFloatArithmetic(t *testing.T) {
	records := map[string][]float64{}
	p := newReadProjection("@", fakeBase{length: 10000})
	values := []float64{1e16, 1, -1e16, math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64, math.MaxFloat64 / 16, -math.MaxFloat64 / 16, 0.1, -0.1, math.Copysign(0, -1)}
	for round := 0; round < 3; round++ {
		for i, value := range values {
			metrics := []float64{value, float64(round)}
			id := fmt.Sprint(i)
			records["abcd:"+id] = metrics
			p.add("abcd", id, metrics)
			assertReadProjectionRecords(t, records, p)
		}
	}
}
