package mesh

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/indexus/go-indexus-core/internal/storage"
)

func TestFirstLotWritesBeforeRemainingRegionIsCopied(t *testing.T) {
	t.Parallel()
	const count = 1100
	net, source, target := streamFixture(t, count)
	ctx := context.Background()
	copied := map[string]bool{}
	var mu sync.Mutex
	var first sync.Once
	probed := false
	net.before = func(request Request) error {
		if request.Kind == "preload" {
			mu.Lock()
			for _, snap := range request.Transfer.Snapshots {
				copied[zoneKey(snap)] = true
			}
			mu.Unlock()
		}
		return nil
	}
	net.after = func(request Request) error {
		if request.Kind != "install-zone" {
			return nil
		}
		var failed error
		first.Do(func() {
			mu.Lock()
			defer mu.Unlock()
			probed = true
			if len(copied) >= count {
				failed = fmt.Errorf("all %d zones were copied before the first authority flip", count)
				return
			}
			z := request.ZoneTransfers[0].Zone
			r := storage.Record{Collection: z.Collection, Location: z.Location, ID: "early-write", Metrics: []float64{1}}
			out, err := target.Handle(ctx, Request{Kind: "write", RequestID: "early-write", Record: &r})
			if err != nil || !out.AppliedLocally || out.AppliedBy != target.Self {
				failed = fmt.Errorf("first lot not writable on receiver: %v", err)
				return
			}
			if _, _, err := source.Store.Apply("forbidden-old-writer", r); err == nil {
				failed = fmt.Errorf("donor still acknowledges the installed lot")
			}
		})
		return failed
	}
	if err := target.Join(ctx); err != nil {
		t.Fatal(err)
	}
	if !probed {
		t.Fatal("no per-lot install exercised")
	}
	rows, err := target.Query(ctx)
	if err != nil {
		t.Fatal(err)
	}
	records := 0
	for _, snap := range rows {
		records += len(snap.Records)
	}
	if records != count+1 {
		t.Fatalf("recovered %d rows, want all seeds and the early ACK", records)
	}
}
