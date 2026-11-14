package zonelog

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A segment whose footer is not "ZLS3" (the earlier gob tail was "ZLS2") is
// not read: Open fails and names the format.
func TestSegmentOfAnotherFormatIsRefused(t *testing.T) {
	dir := t.TempDir()
	opt := Options{MemoryBytes: 128 << 10, NoSync: true}
	s := must(Open(dir, opt))
	rng := rand.New(rand.NewSource(2))
	for i := range 3000 {
		r := Record{Collection: testCollection, Location: randomLocation(rng), ID: fmt.Sprint(i % 700), Metrics: []float64{float64(i)}}
		must(s.Apply([]Mutation{{RequestID: fmt.Sprint("r", i), Record: r}}, nil))
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	s.Close()
	segs, _ := filepath.Glob(filepath.Join(dir, "*.seg"))
	if len(segs) == 0 {
		t.Fatal("no segment")
	}
	raw := must(os.ReadFile(segs[0]))
	copy(raw[len(raw)-4:], "ZLS2")
	if err := os.WriteFile(segs[0], raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, opt); err == nil || !strings.Contains(err.Error(), `"ZLS2"`) {
		t.Fatalf("open: %v", err)
	}
}
