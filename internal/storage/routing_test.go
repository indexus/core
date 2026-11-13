package storage

import (
	"encoding/binary"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

func routingStore(t *testing.T) (*Store, causal.Genesis) {
	t.Helper()
	s, err := OpenWithOptions(filepath.Join(t.TempDir(), "routing.db"), "D", "test", 1<<26, Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	h, err := s.CausalHolder("D")
	if err != nil {
		t.Fatal(err)
	}
	g := causal.Genesis{Cluster: "test", Holder: h}
	if err := s.InitCausal(protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, g); err != nil {
		t.Fatal(err)
	}
	return s, g
}

func TestRoutingQueriesCannotMutateDurableKnowledge(t *testing.T) {
	s, g := routingStore(t)
	r, err := s.CausalRouting()
	if err != nil {
		t.Fatal(err)
	}
	view := r.Current()
	view.Remove("D")
	view.Active = nil
	frontier := r.Frontier()
	frontier["forged"] = 99
	grants, err := r.Grants(causal.Region{})
	if err != nil {
		t.Fatal(err)
	}
	grants[0].Holder.Storage = "forged"
	stats := r.Stats()
	stats.InstalledGrants = 0
	fresh, err := s.CausalRouting()
	if err != nil {
		t.Fatal(err)
	}
	if fresh.Current().Len() != 1 || len(fresh.Frontier()) != 0 || fresh.Stats().InstalledGrants != 1 {
		t.Fatal("query result escaped into the cached durable snapshot")
	}
	holder, _, err := fresh.HolderOfZone(protocol.ZoneKey{ID: protocol.ID{12}})
	if err != nil || holder != g.Holder {
		t.Fatalf("authority changed through a routing query: %v %v", holder, err)
	}
	if _, applied, err := s.Apply("write", Record{Collection: "Demo000000000000", Location: "aa", ID: "row"}); err != nil || !applied {
		t.Fatalf("detached query mutation affected the writer: applied=%v err=%v", applied, err)
	}
}

func TestConcurrentRoutingReadsBuildOneSnapshot(t *testing.T) {
	s, g := routingStore(t)
	var transfers []causal.ZoneTransfer
	for i := 1; i <= 256; i++ {
		var id protocol.ID
		binary.BigEndian.PutUint64(id[4:], uint64(i))
		zone, err := protocol.NewZoneKey("0AABCDEFGH123456", protocol.EncodeName(id))
		if err != nil {
			t.Fatal(err)
		}
		transfers = append(transfers, causal.ZoneTransfer{DataDigest: causal.Hash("fixture frozen bytes"), Operation: "move", Zone: zone, From: g.Holder, To: causal.Holder{VNode: "J", Host: "J", Storage: "disk-j"}, Seq: 1})
	}
	if err := s.MergeCausal(causal.TopologyDelta{ZoneTransfers: transfers}); err != nil {
		t.Fatal(err)
	}
	s.causalCache.Store(nil)
	start := make(chan struct{})
	results := make(chan *causalSnapshot, 32)
	var wait sync.WaitGroup
	for range 32 {
		wait.Go(func() {
			<-start
			r, err := s.CausalRouting()
			if err != nil {
				t.Error(err)
				return
			}
			results <- r.snapshot
		})
	}
	close(start)
	wait.Wait()
	close(results)
	seen := map[*causalSnapshot]bool{}
	for snapshot := range results {
		seen[snapshot] = true
	}
	if len(seen) != 1 {
		t.Fatalf("concurrent readers rebuilt the same immutable snapshot %d times", len(seen))
	}
}

func TestKnowledgeReuseDoesNotReuseLocalFencesAcrossRollback(t *testing.T) {
	s, g := routingStore(t)
	if _, err := s.CaptureCausal("warm", g.Token(), causal.Holder{VNode: "J", Host: "J", Storage: "disk-j"}, causal.Region{}); err != nil {
		t.Fatal(err)
	}
	before, err := s.CausalRouting()
	if err != nil {
		t.Fatal(err)
	}
	record := Record{Collection: "0AABCDEFGH123456", Location: "W000000000000000", ID: "row"}
	zone, err := recordZone(record)
	if err != nil {
		t.Fatal(err)
	}
	rollback := errors.New("rollback fence")
	var firstID int
	for trial := range 2 {
		err := s.db.Update(func(tx *bolt.Tx) error {
			if trial == 0 {
				firstID = tx.ID()
			} else if tx.ID() != firstID {
				t.Fatalf("fixture did not reuse rolled-back transaction ID: %d / %d", tx.ID(), firstID)
			}
			state, err := readCausal(tx)
			if err != nil {
				return err
			}
			transfer := state.Transfers["warm"]
			transfer.Frozen = trial == 0
			transfer.Zones = map[string]ZoneState{sealKey(zone): {Zone: zone}}
			state.Transfers["warm"] = transfer
			if err := putJSON(tx.Bucket(metaBucket), causalKey, state); err != nil {
				return err
			}
			snapshot, err := s.causalSnapshot(tx)
			if err != nil {
				return err
			}
			if snapshot.causalKnowledge != before.snapshot.causalKnowledge {
				t.Fatal("local fence change rebuilt unchanged certified knowledge")
			}
			writable := s.writableIn(snapshot, zone)
			if trial == 0 && !errors.Is(writable, ErrFrozen) {
				t.Fatalf("reused knowledge bypassed the new fence: %v", writable)
			}
			if trial == 1 && writable != nil {
				t.Fatalf("rolled-back fence leaked through transaction ID reuse: %v", writable)
			}
			return rollback
		})
		if !errors.Is(err, rollback) {
			t.Fatalf("rollback: %v", err)
		}
	}
	if _, applied, err := s.Apply("after-rollback", record); err != nil || !applied {
		t.Fatalf("write after rollback: applied=%v err=%v", applied, err)
	}
}
