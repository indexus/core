package indexus

import (
	"fmt"
	"testing"
)

const benchmarkSetsRows = 10_000

// benchmarkSets is one root zone of 10 000 children with five metrics, shared
// by the v1 and IXB2 benchmarks so their bytes and costs compare directly.
func benchmarkSets() map[string]*Set {
	set := NewSet()
	for i := 0; i < benchmarkSetsRows; i++ {
		set.Put(fmt.Sprintf("%06x", i), NewAbelian(i+1, []float64{0, 0, float64(i * 7), float64(i) / 8, float64(i) / 16}))
	}
	return map[string]*Set{"@": set}
}

func BenchmarkEncodeSets(b *testing.B) {
	for _, precision := range []int{8, SetsPrecision, 96} {
		b.Run(fmt.Sprintf("precision-%d", precision), func(b *testing.B) {
			sets := benchmarkSets()
			locations := []string{"@"}
			properties := SetWireProperties()
			var size int
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				body, err := EncodeSets(sets, locations, precision, properties)
				if err != nil || len(body) == 0 {
					b.Fatal("invalid encoded sets", err)
				}
				size = len(body)
			}
			b.ReportMetric(float64(size), "bytes")
		})
	}
}

func BenchmarkEncodeSetsBlock(b *testing.B) {
	sets := benchmarkSets()
	locations := []string{"@"}
	var size int
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		body, err := EncodeSetsBlock(sets, locations, SetsPrecision, nil)
		if err != nil || len(body) == 0 {
			b.Fatal("invalid encoded block", err)
		}
		size = len(body)
	}
	b.ReportMetric(float64(size), "bytes")
}
