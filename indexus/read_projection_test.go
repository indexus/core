package indexus

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
)

func assertReadProjectionParity(t *testing.T, model *Collection, projection *readProjection) {
	t.Helper()
	want := model.List()
	if len(want) != len(projection.sets) {
		t.Fatalf("materialized prefixes: model=%d projection=%d", len(want), len(projection.sets))
	}
	for prefix, expected := range want {
		actual := projection.sets[prefix]
		if actual == nil {
			t.Fatalf("missing prefix %q", prefix)
		}
		check := func(label string, a, b *Abelian) {
			t.Helper()
			if a == nil || b == nil {
				if a != b {
					t.Fatalf("%s: nil aggregate differs", label)
				}
				return
			}
			if !a.IsEqual(b) {
				t.Fatalf("%s: model=%v/%v projection=%v/%v", label, a.Count(), a.Metrics(), b.Count(), b.Metrics())
			}
		}
		check(prefix, expected.Abelian(), actual.Abelian())
		wantChildren, gotChildren := expected.List(), actual.List()
		if len(wantChildren) != len(gotChildren) {
			t.Fatalf("%s: child count differs", prefix)
		}
		for key, value := range wantChildren {
			check(prefix+"/"+key, value, gotChildren[key])
		}
	}
	for entry, prefix := range model.leaves {
		if projection.leaves[entry] != prefix {
			t.Fatalf("leaf %q placed at %q, want %q", entry, projection.leaves[entry], prefix)
		}
	}
}

func TestReadProjectionMatchesCollectionThroughShrinkAndReplacement(t *testing.T) {
	for _, tc := range []struct {
		name     string
		base     Encoder
		alphabet string
	}{
		{"base4", BASE4, "0123"}, {"base64", BASE64, "0123abcd"}, {"binary", fakeBase{length: 2}, "ab"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			model := NewCollection("c", tc.base.Root(), tc.base)
			projection := newReadProjection(tc.base.Root(), tc.base)
			insert := func(location, id string, metrics []float64) {
				model.Add(location, id, metrics, 3)
				projection.add(location, id, metrics)
				assertReadProjectionParity(t, model, projection)
			}
			assertReadProjectionParity(t, model, projection)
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
				// Duplicate then replace, including metric-width changes.
				insert(location, fmt.Sprint(i), []float64{float64(i%19 - 9), float64(i%5) / 8})
				insert(location, fmt.Sprint(i), []float64{float64(-i), 0, float64(i % 7)})
			}
			insert(tc.base.Root(), "root", []float64{9, -2})
		})
	}
}

func TestReadProjectionPreservesAdversarialFloatArithmetic(t *testing.T) {
	// No shrink means every individual arithmetic step has a fixed order;
	// comparison is exact, including cancellation, subnormals and mixed widths.
	model := NewCollection("c", "@", fakeBase{length: 10000})
	projection := newReadProjection("@", fakeBase{length: 10000})
	values := []float64{1e16, 1, -1e16, math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64, math.MaxFloat64 / 16, -math.MaxFloat64 / 16, 0.1, -0.1, math.Copysign(0, -1)}
	for round := 0; round < 3; round++ {
		for i, value := range values {
			metrics := []float64{value, float64(round)}
			model.Add("abcd", fmt.Sprint(i), metrics, 2)
			projection.add("abcd", fmt.Sprint(i), metrics)
			assertReadProjectionParity(t, model, projection)
		}
	}
}
