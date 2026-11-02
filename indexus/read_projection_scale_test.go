package indexus

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestReadProjectionDenseLeafCanLaterSplitDeeper(t *testing.T) {
	p := newReadProjection(BASE64.Root(), BASE64)
	for i := 0; i < 512; i++ {
		p.add("aa", fmt.Sprint(i), []float64{1})
	}
	if got := p.sets[BASE64.Root()].Abelian(); got.Count() != 512 || got.Metric(0) != 512 {
		t.Fatalf("dense total: %v", got)
	}
	p.add("aab", "x", []float64{2})
	p.add("aab", "y", []float64{3})
	if p.sets["aab"] == nil {
		t.Fatal("deeper arrivals never split")
	}
	if got := p.sets["aab"].Abelian(); got.Count() != 2 || got.Metric(0) != 5 {
		t.Fatalf("deeper total: %v", got)
	}
	p.add("aa", "0", []float64{4})
	p.add("aab", "x", []float64{7})
	if got := p.sets[BASE64.Root()].Abelian(); got.Count() != 514 || got.Metric(0) != 525 {
		t.Fatalf("replaced total: count=%d metrics=%v", got.Count(), got.Metrics())
	}
	for entry, prefix := range p.leaves {
		if _, ok := p.sets[prefix].Get(entry); !ok {
			t.Fatalf("stale leaf index %s at %s", entry, prefix)
		}
	}
}

func BenchmarkReadProjectionDense(b *testing.B) {
	for _, n := range []int{256, 512, 1024, 2048, 8192} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			ids := make([]string, n)
			for i := range ids {
				ids[i] = fmt.Sprint(i)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				p := newReadProjection(BASE64.Root(), BASE64)
				for _, id := range ids {
					p.add("aaaa", id, []float64{1})
				}
				if p.sets[BASE64.Root()].Count() != n {
					b.Fatal("wrong count")
				}
			}
		})
	}
}

func TestReadProjectionFallbackUsesCanonicalRecordOrder(t *testing.T) {
	p := newReadProjection(BASE64.Root(), BASE64)
	p.add("a0", "z", []float64{1})
	p.add("a-", "z", []float64{-1e16})
	p.add("a", "z", []float64{1e16})
	result, err := p.resultContext(context.Background(), "a")
	if err != nil || result.Count() != 3 || result.Abelian().Metric(0) != 1 {
		t.Fatalf("fallback rounding/order: %v, %v", result, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, prefix := range []string{"a", BASE64.Root()} {
		if set, err := p.resultContext(ctx, prefix); set != nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled result: %v %v", set, err)
		}
	}
}
