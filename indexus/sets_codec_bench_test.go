package indexus

import (
	"fmt"
	"testing"
)

func BenchmarkEncodeSets(b *testing.B) {
	for _, precision := range []int{8, SetsPrecision, 96} {
		b.Run(fmt.Sprintf("precision-%d", precision), func(b *testing.B) {
			set := NewSet()
			for i := 0; i < 1024; i++ {
				set.Put(fmt.Sprintf("%06x", i), NewAbelian(i+1, []float64{0, 0, float64(i * 7), float64(i) / 8, float64(i) / 16}))
			}
			sets := map[string]*Set{"@": set}
			locations := []string{"@"}
			properties := SetWireProperties()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				body, err := EncodeSets(sets, locations, precision, properties)
				if err != nil || len(body) == 0 {
					b.Fatal("invalid encoded sets", err)
				}
			}
		})
	}
}
