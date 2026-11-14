package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

func TestInventoryPagesPreserveCanonicalPrefixAndRejectChangedOrUnknownCursor(t *testing.T) {
	store, _ := routingStore(t)
	const collection = "0000000000000001"
	for _, key := range []protocol.Key{{Collection: collection, Location: "0"}, {Collection: collection, Location: "00"}, {Collection: collection, Location: "000"}, {Collection: collection, Location: "01"}, {Collection: "0000000000000000", Location: "00"}} {
		for i := 0; i < 3; i++ {
			record := Record{Collection: key.Collection, Location: key.Location, ID: fmt.Sprint(i), Metrics: []float64{float64(i)}}
			if _, _, _, err := store.ApplyRecord(key.Collection+key.Location+record.ID, record); err != nil {
				t.Fatal(err)
			}
		}
	}
	parent, _ := protocol.NewZoneKey(collection, "0")
	child, _ := protocol.NewZoneKey(collection, "00")
	if parent.ID != child.ID {
		t.Fatal("fixture needs coincident parent/child IDs")
	}
	request := InventoryPageRequest{ByteLimit: 1}
	seen := map[string]bool{}
	pages := 0
	var first *InventoryCursor
	for {
		rows, page, err := store.CausalInventoryPage(context.Background(), &parent, request)
		if err != nil {
			t.Fatal(err)
		}
		pages++
		for _, snapshot := range rows {
			for _, record := range snapshot.Records {
				key := record.Location + ":" + record.ID
				if record.Collection != collection || seen[key] {
					t.Fatalf("wrong/duplicate record: %+v", record)
				}
				seen[key] = true
			}
		}
		if first == nil && page.Next != nil {
			copy := *page.Next
			first = &copy
		}
		if page.Done {
			if page.Next != nil {
				t.Fatal("done with cursor")
			}
			break
		}
		if page.Next == nil || page.Watermark == 0 {
			t.Fatal("incomplete page has no valid cursor")
		}
		request.After = page.Next
	}
	if len(seen) != 12 || pages != 12 {
		t.Fatalf("rows=%d pages=%d", len(seen), pages)
	}
	for _, change := range []func(*InventoryCursor){func(c *InventoryCursor) { c.RecordID = "missing" }, func(c *InventoryCursor) { c.Location = "z" }, func(c *InventoryCursor) { c.Watermark++ }} {
		invalid := *first
		change(&invalid)
		rows, _, err := store.CausalInventoryPage(context.Background(), &parent, InventoryPageRequest{After: &invalid, ByteLimit: 1})
		if !errors.Is(err, ErrReadChanged) || rows != nil {
			t.Fatalf("unknown cursor exposed partial result: %v %v", rows, err)
		}
	}
	if _, _, _, err := store.ApplyRecord("after-page", Record{Collection: collection, Location: "00", ID: "new"}); err != nil {
		t.Fatal(err)
	}
	if rows, _, err := store.CausalInventoryPage(context.Background(), &parent, InventoryPageRequest{After: first}); !errors.Is(err, ErrReadChanged) || rows != nil {
		t.Fatalf("changed snapshot accepted: %v", err)
	}
	absent, _ := protocol.NewZoneKey(collection, "z")
	rows, page, err := store.CausalInventoryPage(context.Background(), &absent, InventoryPageRequest{})
	if err != nil || len(rows) != 0 || !page.Done || page.Next != nil || page.Watermark == 0 {
		t.Fatalf("empty completion: %+v %+v %v", rows, page, err)
	}
}

func TestInventoryPagesResumeAfterEmptyZone(t *testing.T) {
	t.Setenv("INDEXUS_STORAGE_ENGINE", EngineBbolt) // an empty zone is a bbolt bucket; zonelog has no zone without rows
	store, _ := routingStore(t)
	empty, _ := protocol.NewZoneKey("Collection000000", "a")
	if err := store.db.Update(func(tx *bolt.Tx) error { _, err := zoneBucket(tx.Bucket(liveBucket), empty); return err }); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := store.ApplyRecord("child", Record{Collection: "Collection000000", Location: "a0", ID: "0"}); err != nil {
		t.Fatal(err)
	}
	rows, page, err := store.CausalInventoryPage(context.Background(), &empty, InventoryPageRequest{ByteLimit: 1})
	if err != nil || len(rows) != 1 || len(rows[0].Records) != 0 || page.Done || page.Next == nil || !page.Next.EndOfZone {
		t.Fatalf("empty zone page: %+v %+v %v", rows, page, err)
	}
	rows, page, err = store.CausalInventoryPage(context.Background(), &empty, InventoryPageRequest{ByteLimit: 1, After: page.Next})
	if err != nil || len(rows) != 1 || len(rows[0].Records) != 1 || rows[0].Zone.Location != "a0" || !page.Done {
		t.Fatalf("resume empty zone: %+v %+v %v", rows, page, err)
	}
}

type cancelDuringScan struct {
	context.Context
	cancel context.CancelFunc
	calls  atomic.Int32
}

func (c *cancelDuringScan) Err() error {
	if c.calls.Add(1) == 8 {
		c.cancel()
	}
	return c.Context.Err()
}
func TestInventoryScansStopOnCancellationWithoutPartialSuccess(t *testing.T) {
	store, _ := routingStore(t)
	for i := 0; i < 32; i++ {
		if _, _, _, err := store.ApplyRecord(fmt.Sprint(i), Record{Collection: "Collection000000", Location: "a", ID: fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	zone, _ := protocol.NewZoneKey("Collection000000", "a")
	for _, paged := range []bool{false, true} {
		t.Run(fmt.Sprint(paged), func(t *testing.T) {
			base, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx := &cancelDuringScan{Context: base, cancel: cancel}
			var rows []Snapshot
			var err error
			if paged {
				rows, _, err = store.CausalInventoryPage(ctx, &zone, InventoryPageRequest{})
			} else {
				rows, err = store.InventoryContext(ctx, false)
			}
			if !errors.Is(err, context.Canceled) || rows != nil {
				t.Fatalf("scan returned partial success: rows=%d err=%v", len(rows), err)
			}
		})
	}
}

func TestInventoryPageKeepsGlobalFreezeAndUninstalledEmptyShardGuards(t *testing.T) {
	t.Run("frozen sibling", func(t *testing.T) {
		store, genesis := routingStore(t)
		record := Record{Collection: "Collection000000", Location: "a", ID: "row"}
		if _, _, _, err := store.ApplyRecord("seed", record); err != nil {
			t.Fatal(err)
		}
		if _, err := store.CaptureCausal("freeze", genesis.Token(), causal.Holder{VNode: "J", Host: "J", Storage: "disk-j"}, causal.Region{}); err != nil {
			t.Fatal(err)
		}
		zone, _ := recordZone(record)
		if _, err := store.FreezeZone("freeze", zone); err != nil {
			t.Fatal(err)
		}
		absent, _ := protocol.NewZoneKey("Collection000000", "z")
		if rows, _, err := store.CausalInventoryPage(context.Background(), &absent, InventoryPageRequest{}); !errors.Is(err, ErrFrozen) || rows != nil {
			t.Fatalf("frozen sibling hidden by empty page: %v", err)
		}
	})
	t.Run("uninstalled empty shard", func(t *testing.T) {
		source, genesis := routingStore(t)
		target, err := Open(filepath.Join(t.TempDir(), "target.db"), "J", "test", 1<<26)
		if err != nil {
			t.Fatal(err)
		}
		defer target.Close()
		holder, _ := target.CausalHolder("target")
		state, _ := source.CausalState()
		if err = target.InitCausalReceiver(state.Root, genesis); err != nil {
			t.Fatal(err)
		}
		offer, err := source.PrepareCausal("empty", genesis.Token(), holder, causal.Region{})
		if err != nil {
			t.Fatal(err)
		}
		if err = target.StageCausal(offer); err != nil {
			t.Fatal(err)
		}
		certificate, err := source.EmitCausal("empty")
		if err != nil {
			t.Fatal(err)
		}
		if err = target.MergeCausal(causal.TopologyDelta{Certificates: []causal.Certificate{certificate}}); err != nil {
			t.Fatal(err)
		}
		absent, _ := protocol.NewZoneKey("Collection000000", "z")
		if rows, _, err := target.CausalInventoryPage(context.Background(), &absent, InventoryPageRequest{}); !errors.Is(err, ErrNotReady) || rows != nil {
			t.Fatalf("uninstalled empty page presented complete: %v", err)
		}
	})
}

func TestMetricsProjectionUsesProjectedPageBudgetAndPreservesFullContent(t *testing.T) {
	s, _ := routingStore(t)
	for i := 0; i < 12; i++ {
		_, _, _, err := s.ApplyRecord(fmt.Sprint(i), Record{Collection: "Demo000000000000", Location: "aa", ID: fmt.Sprint(i), Metrics: []float64{float64(i)}, Payload: json.RawMessage(`{"text":"` + string(bytes.Repeat([]byte("x"), 8192)) + `"}`)})
		if err != nil {
			t.Fatal(err)
		}
	}
	z, _ := protocol.NewZoneKey("Demo000000000000", "a")
	full, page, err := s.CausalInventoryPage(context.Background(), &z, InventoryPageRequest{ByteLimit: 4096})
	if err != nil || page.Done || len(full) != 1 || len(full[0].Records[0].Payload) == 0 {
		t.Fatalf("full content changed: %v %v", page, err)
	}
	projected, page, err := s.CausalInventoryPage(context.Background(), &z, InventoryPageRequest{ByteLimit: 4096, MetricsOnly: true})
	if err != nil || !page.Done || len(projected) != 1 || len(projected[0].Records) != 12 {
		t.Fatalf("projected budget: %v %v", page, err)
	}
	for _, r := range projected[0].Records {
		if len(r.Payload) != 0 || r.Collection != "Demo000000000000" || r.Location != "aa" || len(r.Metrics) != 1 {
			t.Fatal(r)
		}
	}
}
