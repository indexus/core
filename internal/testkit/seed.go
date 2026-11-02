package testkit

import (
	"math/rand"
	"os"
	"strconv"
	"testing"
	"time"
)

// Seed returns a rand source. INDEXUS_SEED overrides the clock so a failure
// can be replayed. The seed is logged immediately.
func Seed(t testing.TB) (*rand.Rand, int64) {
	t.Helper()
	s := time.Now().UnixNano()
	if v := os.Getenv("INDEXUS_SEED"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			t.Fatalf("INDEXUS_SEED=%q: %v", v, err)
		}
		s = n
	}
	t.Logf("seed=%d", s)
	return rand.New(rand.NewSource(s)), s
}

// DumpSeedOnFailure logs seed and step when the test fails.
func DumpSeedOnFailure(t testing.TB, seed int64, step *int) {
	t.Helper()
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		n := 0
		if step != nil {
			n = *step
		}
		t.Logf("seed=%d step=%d", seed, n)
	})
}
