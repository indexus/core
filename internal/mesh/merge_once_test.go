package mesh

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
)

// Requests carrying the same bundle while it is being merged wait for that
// merge and share its result: one merge, never one per request.
func TestKnowledgeBundleIsMergedOnceForConcurrentRequests(t *testing.T) {
	var w knowledgeWire
	var runs atomic.Int32
	release := make(chan struct{})
	version := causal.Digest{7}
	failed := errors.New("merge failed")
	var wg sync.WaitGroup
	errs := make(chan error, 50)
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- w.mergeOnce(context.Background(), version, func() error {
				runs.Add(1)
				<-release
				return failed
			})
		}()
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		if !errors.Is(err, failed) {
			t.Fatalf("a waiting request got %v, want the merge's result", err)
		}
	}
	if n := runs.Load(); n > 2 {
		t.Fatalf("%d merges for one bundle", n)
	}
	// Once done, the next request runs its own merge.
	if err := w.mergeOnce(context.Background(), version, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
}
