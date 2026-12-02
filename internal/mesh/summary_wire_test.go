package mesh

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"slices"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
)

// summaryPage is a poll page as a host answers it: its own endpoint, a few
// collections, sorted boundaries.
func summaryPage(rng *rand.Rand, n, metrics int) Response {
	holder := causal.Endpoint{Owner: causal.Owner{VNode: "Wq7vFe904aKtP6sj", Storage: "s-7f3a9c"}, Host: "https://10.77.7.82:44125", Epoch: 7}
	cs := make([]Contribution, n)
	for i := range cs {
		loc := make([]byte, 3+rng.Intn(6))
		for j := range loc {
			loc[j] = alphabet64[rng.Intn(64)]
		}
		c := Contribution{
			Epoch: 7, Holder: holder, Collection: fmt.Sprintf("0AABCDEFG%07d", rng.Intn(16)),
			Location: string(loc), Revision: uint64(rng.Intn(1 << 30)), Generation: 42, Count: rng.Intn(5000),
			Metrics: make([]float64, metrics),
		}
		for m := range c.Metrics {
			c.Metrics[m] = rng.NormFloat64() * 1e3
		}
		switch rng.Intn(4) {
		case 0:
			c.Exact = c.Location
		case 1:
			c.Exact = c.Location + "Q"
		}
		if rng.Intn(2) == 0 {
			c.Digest = fmt.Sprintf("%064x", rng.Intn(4))
		}
		c.Incomplete = rng.Intn(50) == 0
		cs[i] = c
	}
	slices.SortFunc(cs, func(a, b Contribution) int {
		if a.Collection != b.Collection {
			return map[bool]int{true: -1, false: 1}[a.Collection < b.Collection]
		}
		return map[bool]int{true: -1, false: 1}[a.Location < b.Location]
	})
	return Response{SummaryStatus: &SummaryStatus{Holder: holder, Epoch: 7, Revision: 991, Unavailable: rng.Intn(2) == 0}, Contributions: cs, SummaryMore: rng.Intn(2) == 0}
}

// SUM-WIRE-1: IXS1 gives back every summary field it was given.
func TestIXS1GivesBackTheSummary(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for round := range 200 {
		want := summaryPage(rng, rng.Intn(40), rng.Intn(14))
		if round%7 == 0 {
			want.SummaryStatus = nil
		}
		if round%11 == 0 && len(want.Contributions) > 0 {
			want.Contributions[0].Metrics = []float64{math.NaN(), math.Inf(-1), -0.0, math.SmallestNonzeroFloat64}
			want.Contributions[0].Count = -3
		}
		if len(want.Contributions) == 0 {
			want.Contributions = nil
		}
		got, err := DecodeSummary(AppendSummary(nil, want))
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		for i := range want.Contributions {
			if len(want.Contributions[i].Metrics) == 0 {
				want.Contributions[i].Metrics = nil
			}
			for m, v := range want.Contributions[i].Metrics {
				if math.Float64bits(v) != math.Float64bits(got.Contributions[i].Metrics[m]) {
					t.Fatalf("round %d contribution %d metric %d: %v, want %v", round, i, m, got.Contributions[i].Metrics[m], v)
				}
			}
			got.Contributions[i].Metrics, want.Contributions[i].Metrics = nil, nil
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("round %d: got %+v\nwant %+v", round, got, want)
		}
	}
}

// A malformed or cut body is refused, never read past its end.
func TestIXS1RefusesACutBody(t *testing.T) {
	body := AppendSummary(nil, summaryPage(rand.New(rand.NewSource(2)), 30, 5))
	for n := range len(body) {
		if _, err := DecodeSummary(body[:n]); err == nil {
			t.Fatalf("a body cut at %d of %d bytes was read", n, len(body))
		}
	}
	flipped := slices.Clone(body)
	flipped[20] ^= 0xff
	_, _ = DecodeSummary(flipped) // no panic
	if _, err := DecodeSummary(append(slices.Clone(body), 0)); err == nil {
		t.Fatal("a byte past the end was accepted")
	}
}

// A full poll page (8192 boundaries) answered in JSON and in IXS1: the bytes,
// and the CPU of the host writing it and of the poller reading it.
func BenchmarkSummaryPage(b *testing.B) {
	for _, metrics := range []int{4, 13} {
		page := summaryPage(rand.New(rand.NewSource(3)), 8192, metrics)
		envelope := struct{ Response Response }{page}
		raw, _ := json.Marshal(envelope)
		bin := AppendSummary(nil, page)
		b.Run(fmt.Sprintf("json/metrics-%d/encode", metrics), func(b *testing.B) {
			b.SetBytes(int64(len(raw)))
			for range b.N {
				if _, err := json.Marshal(envelope); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("json/metrics-%d/decode", metrics), func(b *testing.B) {
			b.SetBytes(int64(len(raw)))
			for range b.N {
				var out struct{ Response Response }
				if err := json.Unmarshal(raw, &out); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("ixs1/metrics-%d/encode", metrics), func(b *testing.B) {
			b.SetBytes(int64(len(bin)))
			buf := make([]byte, 0, len(bin))
			for range b.N {
				buf = AppendSummary(buf[:0], page)
			}
		})
		b.Run(fmt.Sprintf("ixs1/metrics-%d/decode", metrics), func(b *testing.B) {
			b.SetBytes(int64(len(bin)))
			for range b.N {
				if _, err := DecodeSummary(bin); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Logf("metrics %d: %d bytes in JSON, %d in IXS1", metrics, len(raw), len(bin))
	}
}
