package zonelog

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Rows wider than 255 metrics (embeddings) are written IXR2 and in wide
// pages; narrow rows keep IXR1 and narrow pages. Both read back exact, in the
// memtable, in segments, across merges and after a reopen, and their sums
// are the sums of what was written.
func TestWideRowsRoundTripAndSum(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(4))
	live := map[string]Record{}
	widths := []int{3, 300, 1536, 4096}
	write := func(r Record) {
		t.Helper()
		if err := s.Apply([]Record{r}); err != nil {
			t.Fatal(err)
		}
		key := r.Location + "/" + r.ID
		if r.Deleted {
			delete(live, key)
		} else {
			live[key] = r
		}
	}
	record := func(i int) Record {
		m := make([]float64, widths[rng.Intn(len(widths))])
		for j := range m {
			m[j] = float64(rng.Intn(1000) - 500)
		}
		loc := string(alphabet[rng.Intn(4)]) + string(alphabet[rng.Intn(64)])
		return Record{Collection: testCollection, Location: loc, ID: fmt.Sprint(i % 700), Metrics: m}
	}
	check := func(when string) {
		t.Helper()
		for _, want := range live {
			got, ok, err := s.Get(testCollection, want.Location, want.ID)
			if err != nil || !ok || len(got.Metrics) != len(want.Metrics) {
				t.Fatalf("%s: %s/%s: ok=%v err=%v %d metrics, want %d", when, want.Location, want.ID, ok, err, len(got.Metrics), len(want.Metrics))
			}
			for j := range want.Metrics {
				if got.Metrics[j] != want.Metrics[j] {
					t.Fatalf("%s: %s/%s metric %d: %v, want %v", when, want.Location, want.ID, j, got.Metrics[j], want.Metrics[j])
				}
			}
		}
		sums, err := s.Children(testCollection, "@")
		if err != nil {
			t.Fatal(err)
		}
		for c := 0; c < 4; c++ {
			want := make([]float64, 4096)
			var count int64
			for _, r := range live {
				if r.Location[0] == alphabet[c] {
					count++
					for j, v := range r.Metrics {
						want[j] += v
					}
				}
			}
			got := sums[1+c]
			if got.Count != count {
				t.Fatalf("%s: child %c counts %d, want %d", when, alphabet[c], got.Count, count)
			}
			for j, v := range want {
				var g float64
				if j < len(got.Metrics) {
					g = got.Metrics[j]
				}
				if g != v {
					t.Fatalf("%s: child %c metric %d sums %v, want %v", when, alphabet[c], j, g, v)
				}
			}
		}
	}
	for round := 0; round < 4; round++ {
		for i := 0; i < 400; i++ {
			r := record(round*400 + i)
			if rng.Intn(8) == 0 {
				for _, l := range live {
					r = Record{Collection: testCollection, Location: l.Location, ID: l.ID, Deleted: true}
					break
				}
			}
			write(r)
		}
		check(fmt.Sprintf("round %d memtable", round))
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
		check(fmt.Sprintf("round %d segments", round))
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if s, err = Open(dir, Options{NoSync: true}); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	check("reopened")
	if !hasMagic(t, dir, "ZLS4") {
		t.Fatalf("no segment holds the wide rows as ZLS4")
	}
	if err := s.Apply([]Record{{Collection: testCollection, Location: "ab", ID: "too-wide", Metrics: make([]float64, MaxMetrics+1)}}); err == nil {
		t.Fatalf("a row wider than MaxMetrics was accepted")
	}
}

// A store of narrow rows writes the format it always wrote.
func TestNarrowRowsKeepTheirFormat(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 300; i++ {
		if err := s.Apply([]Record{{Collection: testCollection, Location: "ab", ID: fmt.Sprint(i), Metrics: make([]float64, 255)}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	s.Close()
	if hasMagic(t, dir, "ZLS4") || !hasMagic(t, dir, "ZLS3") {
		t.Fatalf("narrow rows changed the segment format")
	}
}

func hasMagic(t *testing.T, dir, magic string) bool {
	t.Helper()
	files, _ := filepath.Glob(filepath.Join(dir, "*.seg"))
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(string(b), magic) {
			return true
		}
	}
	return false
}
