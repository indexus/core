package zonelog

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
)

// rewrittenStore holds records written, then rewritten in place, through a
// small memory so that they spread over many segments.
func rewrittenStore(tb testing.TB, records, rewrites int) (*Store, []Record) {
	return rewrittenStoreOf(tb, records, rewrites, 8<<20)
}

func rewrittenStoreOf(tb testing.TB, records, rewrites, memory int) (*Store, []Record) {
	tb.Helper()
	s, err := Open(tb.TempDir(), Options{NoSync: true, MemoryBytes: memory})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { s.Close() })
	rng := rand.New(rand.NewSource(1))
	all := make([]Record, records)
	apply := func(batch []Record) {
		if err := s.Apply(batch); err != nil {
			tb.Fatal(err)
		}
	}
	for i := 0; i < records; i += 256 {
		batch := make([]Record, 0, 256)
		for j := i; j < min(i+256, records); j++ {
			all[j] = benchRecord(rng, j)
			batch = append(batch, all[j])
		}
		apply(batch)
	}
	for i := 0; i < rewrites; i += 256 {
		batch := make([]Record, 0, 256)
		for range min(256, rewrites-i) {
			r := all[rng.Intn(records)]
			r.Metrics = append([]float64(nil), r.Metrics...)
			r.Metrics[0] = rng.Float64()
			batch = append(batch, r)
		}
		apply(batch)
	}
	if err := s.Flush(); err != nil {
		tb.Fatal(err)
	}
	s.work.Wait() // no merge running under a measure
	return s, all
}

// childrenUncached is Children's spans read without the kept segment parts.
func childrenUncached(t *testing.T, sn *Snapshot, collection, zone string) [65]span {
	t.Helper()
	sn.s.mu.RLock()
	col := sn.s.cols[collection]
	sn.s.mu.RUnlock()
	lo, hi, err := zoneRange(col, zone)
	if err != nil {
		t.Fatal(err)
	}
	scratch := childScratchPool.Get().(*childScratch)
	defer scratch.release()
	bounds := scratch.bounds[:]
	bounds[0], bounds[65] = lo, hi
	depth := int(lo[headLen-1])
	for c := range 64 {
		b := scratch.heads[c*headLen : (c+1)*headLen : (c+1)*headLen]
		copy(b, lo)
		at := 6 * depth
		w := uint16(c) << 10 >> (at % 8)
		b[2+at/8] |= byte(w >> 8)
		if at/8+1 < locLen {
			b[2+at/8+1] |= byte(w)
		}
		b[headLen-1] = byte(depth + 1)
		bounds[1+c] = b
	}
	var out [65]span
	if err := sn.spansInto(bounds, out[:]); err != nil {
		t.Fatal(err)
	}
	for i := range out {
		out[i] = span{sum: append(sums(nil), out[i].sum...), first: append([]byte(nil), out[i].first...), last: append([]byte(nil), out[i].last...)}
	}
	return out
}

// CHILD-CACHE-1: the kept parts of segments give the children a read of every
// segment gives, through rewrites, flushes and merges, warm or cold.
func TestKeptSegmentPartsGiveTheSameChildren(t *testing.T) {
	s, all := rewrittenStore(t, 60_000, 40_000)
	s.mu.RLock()
	segs := len(s.segs)
	s.mu.RUnlock()
	if segs < 3 {
		t.Fatalf("%d segments, want several", segs)
	}
	for pass := range 2 { // cold, then warm
		for i, r := range all[:40] {
			zone := r.Location[:i%4]
			got, err := s.Children(testCollection, zone)
			if err != nil {
				t.Fatal(err)
			}
			sn := s.Snapshot()
			want := childrenUncached(t, sn, testCollection, zone)
			sn.Close()
			for c := range 65 {
				count := int64(math.Round(want[c].sum.at(1)))
				if got[c].Count != count {
					t.Fatalf("pass %d zone %q child %d: count %d, want %d", pass, zone, c, got[c].Count, count)
				}
				for m, v := range got[c].Metrics {
					if w := want[c].sum.at(3 + m); math.Abs(v-w) > 1e-9*math.Max(1, math.Abs(w)) {
						t.Fatalf("pass %d zone %q child %d metric %d: %v, want %v", pass, zone, c, m, v, w)
					}
				}
			}
		}
	}
	if s.children.recent.Len() == 0 {
		t.Fatal("no segment part kept")
	}
}

// The cost of a zone's children with many segments, the parts of the
// segments kept (the summary's case) or read every time.
func BenchmarkChildrenOfManySegments(b *testing.B) {
	s, all := rewrittenStoreOf(b, 200_000, 200_000, 64<<20)
	s.mu.RLock()
	b.Logf("%d segments", len(s.segs))
	s.mu.RUnlock()
	for _, kept := range []bool{true, false} {
		for _, depth := range []int{0, 2, 3, 4} {
			b.Run(fmt.Sprintf("kept-%v/depth-%d", kept, depth), func(b *testing.B) {
				for i := range b.N {
					if !kept {
						s.children = newChildCache(0)
					}
					if _, err := s.Children(testCollection, all[i%64].Location[:depth]); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
	s.children = newChildCache(s.opt.MemoryBytes / 32)
}
