package mesh

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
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
	if value := os.Getenv("INDEXUS_SCALE_VNODES"); value != "" {
		var err error
		count, err = strconv.Atoi(value)
		if err != nil || count < 2 || count > 128 {
			t.Fatal("INDEXUS_SCALE_VNODES must be 2..128")
		}
	}
	zones := 256
	if value := os.Getenv("INDEXUS_SCALE_ZONES"); value != "" {
		var err error
		zones, err = strconv.Atoi(value)
		if err != nil || zones < 32 || zones > 262144 {
			t.Fatal("INDEXUS_SCALE_ZONES must be 32..262144")
		}
	}
	net, nodes := meshFixture(t, count)
	for i := 1; i < count; i++ {
		nodes[i].VNode.ID = tree.ID{byte(1 + i*29), 1}
	}
	errLostInstallACK := errors.New("injected lost install ACK")
	var lost sync.Map
	if os.Getenv("INDEXUS_SCALE_LOSE_INSTALL_ACK") == "1" {
		net.after = func(request Request) error {
			if request.Kind == "install-zone" {
				if _, already := lost.LoadOrStore(request.Operation, true); !already {
					return errLostInstallACK
				}
			}
			return nil
		}
	}
	timeout := count * 5
	if value := os.Getenv("INDEXUS_SCALE_TIMEOUT_SECONDS"); value != "" {
		var err error
		timeout, err = strconv.Atoi(value)
		if err != nil || timeout < 1 || timeout > 1800 {
			t.Fatal("INDEXUS_SCALE_TIMEOUT_SECONDS must be 1..1800")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(timeout)*time.Second)
	defer cancel()
	const alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_"
	acked := map[string]bool{}
	var ackMu sync.Mutex
	apply := func(id string, i int) error {
		r := storage.Record{Collection: "Demo000000000000", Location: string([]byte{alphabet[i%64], alphabet[(i/64)%64], alphabet[(i/4096)%64]}), ID: id, Metrics: []float64{1}}
		if _, err := nodes[0].Write(ctx, id, r); err != nil {
			return err
		}
		ackMu.Lock()
		acked[id] = true
		ackMu.Unlock()
		return nil
	}
	retryApply := func(id string, i int) error {
		for {
			err := apply(id, i)
			if err == nil {
				return nil
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !errors.Is(err, storage.ErrFrozen) && !errors.Is(err, storage.ErrNotReady) && !errors.Is(err, storage.ErrNotOwner) && !errors.Is(err, storage.ErrWriteOverload) {
				return err
			}
			time.Sleep(time.Millisecond)
		}
	}
	write := func(id string, i int) {
		t.Helper()
		if err := retryApply(id, i); err != nil {
			t.Fatal(err)
		}
	}
	for i := range zones {
		write(fmt.Sprintf("seed-%d", i), i)
	}
	stop, stopped := make(chan struct{}), make(chan error, 1)
	if os.Getenv("INDEXUS_SCALE_CONCURRENT") == "1" {
		go func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					stopped <- nil
					return
				default:
				}
				location := i * 7919 % zones
				if os.Getenv("INDEXUS_SCALE_NEW_ZONES") == "1" && i < zones/2 {
					// A finite burst lets the test require closure; unbounded
					// births can legitimately keep the warm operation open.
					location = zones + i
				}
				for {
					err := apply(fmt.Sprintf("concurrent-%d", i), location)
					if err == nil {
						break
					}
					if ctx.Err() != nil {
						stopped <- ctx.Err()
						return
					}
					if !errors.Is(err, storage.ErrFrozen) && !errors.Is(err, storage.ErrNotReady) && !errors.Is(err, storage.ErrNotOwner) && !errors.Is(err, storage.ErrWriteOverload) {
						stopped <- err
						return
					}
					time.Sleep(time.Millisecond)
				}
				time.Sleep(time.Millisecond)
			}
		}()
	} else {
		stopped <- nil
	}
	var stopOnce sync.Once
	stopWrites := func() { stopOnce.Do(func() { close(stop) }) }
	defer stopWrites()
	started := time.Now()
	parallel := 1
	if value := os.Getenv("INDEXUS_SCALE_PARALLEL"); value != "" {
		var err error
		parallel, err = strconv.Atoi(value)
		if err != nil || parallel < 1 || parallel > 8 {
			t.Fatal("INDEXUS_SCALE_PARALLEL must be 1..8")
		}
	}
	jobs := make(chan int)
	failures := make(chan error, count)
	var joins sync.WaitGroup
	for range parallel {
		joins.Go(func() {
			for i := range jobs {
				var joinErr error
				for {
					joinErr = nodes[i].Join(ctx)
					if joinErr == nil || !errors.Is(joinErr, errLostInstallACK) || ctx.Err() != nil {
						break
					}
				}
				if joinErr != nil {
					failures <- joinErr
					continue
				}
				for j := range 16 {
					if err := retryApply(fmt.Sprintf("after-%d-%d", i, j), i*31+j); err != nil {
						failures <- err
						break
					}
				}
			}
		})
	}
	for i := 1; i < count; i++ {
		jobs <- i
	}
	close(jobs)
	joins.Wait()
	close(failures)
	for err := range failures {
		t.Fatal(err)
	}

	stopWrites()
	if err := <-stopped; err != nil {
		t.Fatal(err)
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
	t.Logf("vnodes=%d zones=%d ACKs=%d observed_rows=%d join_and_audit=%v concurrent=%s parallel=%d lost_install_ack=%s new_zones=%s", count, zones, len(acked), len(seen), time.Since(started), os.Getenv("INDEXUS_SCALE_CONCURRENT"), parallel, os.Getenv("INDEXUS_SCALE_LOSE_INSTALL_ACK"), os.Getenv("INDEXUS_SCALE_NEW_ZONES"))
	for i := range 32 {
		r := storage.Record{Collection: "Demo000000000000", Location: string([]byte{alphabet[i*2], '0', '0'}), ID: fmt.Sprintf("authority-probe-%d", i), Metrics: []float64{1}}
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
