package storage

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/protocol"
)

func TestPlanningStatsContentionOnWriters(t *testing.T) {
	store, _ := routingStore(t)

	// Seed 12,000 distinct zones (typical hot vnode before split).
	const totalZones = 12000
	const batch = 250
	for base := 0; base < totalZones; base += batch {
		if err := store.update(func(tx *Tx) error {
			for i := 0; i < batch; i++ {
				id := base + i
				col := fmt.Sprintf("u%015d", id%64)
				loc := fmt.Sprintf("A%015d", id)
				zk, err := protocol.NewZoneKey(col, loc)
				if err != nil {
					return err
				}
				rec := Record{
					Collection: col,
					Location:   loc,
					ID:         fmt.Sprintf("w%d", id),
					Metrics:    []float64{1},
				}
				if _, _, err := tx.putRecord(zk, rec); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Measure one PlanningStats call alone + concurrent writer stall.
	var stop atomic.Bool
	var maxWriteWait atomic.Int64
	doneWriter := make(chan struct{})
	go func() {
		defer close(doneWriter)
		i := 0
		for !stop.Load() {
			started := time.Now()
			_ = store.update(func(tx *Tx) error {
				return tx.put(rowsKey(fmt.Sprintf("tick-%d", i)), []byte("x"))
			})
			d := time.Since(started)
			for {
				cur := maxWriteWait.Load()
				if int64(d) <= cur || maxWriteWait.CompareAndSwap(cur, int64(d)) {
					break
				}
			}
			i++
			time.Sleep(5 * time.Millisecond)
		}
	}()

	t0 := time.Now()
	stats, err := store.PlanningStats()
	scanDur := time.Since(t0)
	stop.Store(true)
	<-doneWriter
	if err != nil {
		t.Fatal(err)
	}
	cs := store.CommitStats()
	rowsMax := time.Duration(cs.Stages["rows_lock"].MaxNanos)
	t.Logf("zones=%d PlanningStats=%v maxWriteWait=%v rows_lock_max=%v write_lock_max=%v",
		len(stats), scanDur.Round(time.Millisecond),
		time.Duration(maxWriteWait.Load()).Round(time.Millisecond),
		rowsMax.Round(time.Millisecond),
		time.Duration(cs.Stages["write_lock"].MaxNanos).Round(time.Millisecond))
	if len(stats) != totalZones {
		t.Fatalf("PlanningStats returned %d zones, want %d", len(stats), totalZones)
	}
	if scanDur >= 10*time.Millisecond && rowsMax > scanDur/2 {
		t.Fatalf("PlanningStats held rowsMu for %v (total scan %v); expected paged release", rowsMax, scanDur)
	}
}
