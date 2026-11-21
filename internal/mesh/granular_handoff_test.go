package mesh

import (
	"context"
	"fmt"
	"github.com/indexus/go-indexus-core/internal/tree"
	"sync"
	"testing"
	"time"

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

func TestGranularScaleKeepsACKsAndOneWriterAcrossVnodes(t *testing.T) {
	t.Parallel()
	count := 8
	if testing.Short() {
		count = 4
	}
	_, nodes := meshFixture(t, count)
	for i := 1; i < count; i++ {
		nodes[i].VNode.ID = tree.ID{byte(1 + i*29), 1}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	const alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_"
	acked := map[string]bool{}
	write := func(id string, i int) {
		t.Helper()
		r := storage.Record{Collection: "Demo000000000000", Location: string([]byte{alphabet[i%64], alphabet[(i/64)%64]}), ID: id, Metrics: []float64{1}}
		if _, err := nodes[0].Write(ctx, id, r); err != nil {
			t.Fatal(err)
		}
		acked[id] = true
	}
	for i := range 256 {
		write(fmt.Sprintf("seed-%d", i), i)
	}
	for i := 1; i < count; i++ {
		if err := nodes[i].Join(ctx); err != nil {
			t.Fatal(err)
		}
		// Clients keep using the initial entry point through every split.
		for j := range 16 {
			write(fmt.Sprintf("after-%d-%d", i, j), i*31+j)
		}
	}
	hosts := make([]string, count)
	for i, node := range nodes {
		hosts[i] = node.Self.Host
	}
	for range 2 {
		for _, node := range nodes {
			if err := node.Sync(ctx, hosts); err != nil {
				t.Fatal(err)
			}
			if err := node.Rebalance(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	rows, err := nodes[0].Query(ctx)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	for _, snap := range rows {
		for _, r := range snap.Records {
			seen[r.ID]++
		}
	}
	for id := range acked {
		if seen[id] != 1 {
			t.Fatalf("ACK %s present %d times", id, seen[id])
		}
	}
	for i := range 32 {
		r := storage.Record{Collection: "Demo000000000000", Location: string([]byte{alphabet[i*2], '0'}), ID: fmt.Sprintf("authority-probe-%d", i), Metrics: []float64{1}}
		writers := 0
		for _, node := range nodes {
			if _, _, err := node.Store.Apply(r.ID, r); err == nil {
				writers++
			}
		}
		if writers != 1 {
			t.Fatalf("zone %s has %d ACK writers", r.Location, writers)
		}
	}
}
