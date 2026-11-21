package mesh

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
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

// Unified FLIP-UNIT + granular copy: the hottest unit copies, flips and accepts
// writes on the receiver BEFORE the rest of the region is even copied.
func TestGranularHandoffFlipsHottestUnitFirstBeforeRegionCopies(t *testing.T) {
	t.Parallel()
	const count = 256
	net, source, target := streamFixture(t, count)
	hotKey := tree.Key{Collection: fmt.Sprintf("collection-%05d", count-1), Location: "aa"}
	source.Heat = func(k tree.Key) int64 {
		if k == hotKey {
			return 1000
		}
		return 0
	}
	ctx := context.Background()
	copied := map[string]bool{}
	var mu sync.Mutex
	var first sync.Once
	var hotFirst bool
	net.before = func(request Request) error {
		if request.Kind == "preload" && request.Transfer != nil {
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
			if len(copied) >= count {
				failed = fmt.Errorf("all %d zones copied before hottest unit flipped", count)
				return
			}
			for _, zt := range request.ZoneTransfers {
				if zt.Zone.Key() == hotKey {
					hotFirst = true
					break
				}
			}
			if !hotFirst {
				failed = fmt.Errorf("first installed lot did not contain hot zone %v", hotKey)
				return
			}
			r := storage.Record{Collection: hotKey.Collection, Location: hotKey.Location, ID: "hot-early-write", Metrics: []float64{42}}
			out, err := target.Handle(ctx, Request{Kind: "write", RequestID: "hot-early-write", Record: &r})
			if err != nil || !out.AppliedLocally || out.AppliedBy != target.Self {
				failed = fmt.Errorf("hot zone not writable on receiver after first flip: %+v %v", out, err)
			}
		})
		return failed
	}
	if err := target.Join(ctx); err != nil {
		t.Fatal(err)
	}
	if !hotFirst {
		t.Fatal("first lot install never observed")
	}
	rows, err := target.Query(ctx)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, snap := range rows {
		for _, r := range snap.Records {
			if r.ID == "hot-early-write" {
				found = true
			}
		}
	}
	if !found {
		t.Fatal("early write on hot zone lost after consolidation")
	}
}

// Mid-lot fault recovery: a lot cut after FreezeZones finishes first on retry,
// and a lost install-zone ACK replayed via resumeZoneInstalls never overwrites
// live writes already acknowledged on the receiver.
func TestGranularHandoffResumesFrozenAndLostACKWithoutOverwritingLiveWrites(t *testing.T) {
	t.Parallel()
	net, source, target := streamFixture(t, 128)
	source.FlipUnitZones = 32
	ctx := context.Background()

	var stageFail, installFail atomic.Bool
	var frozenFirst tree.ZoneKey
	var liveZone tree.ZoneKey
	var mu sync.Mutex
	var firstResumedHasFrozen bool
	var checkResumed atomic.Bool

	net.before = func(request Request) error {
		if request.Kind == "stage-zone" && !stageFail.Swap(true) {
			if len(request.Seals) > 0 {
				mu.Lock()
				frozenFirst = request.Seals[0].Zone
				mu.Unlock()
			}
			return fmt.Errorf("injected mid-lot stage failure after freeze")
		}
		if request.Kind == "stage-zone" && checkResumed.Swap(false) {
			mu.Lock()
			want := frozenFirst
			mu.Unlock()
			for _, seal := range request.Seals {
				if seal.Zone == want {
					mu.Lock()
					firstResumedHasFrozen = true
					mu.Unlock()
					break
				}
			}
		}
		return nil
	}
	net.after = func(request Request) error {
		if request.Kind == "install-zone" && !installFail.Swap(true) {
			z := request.ZoneTransfers[0].Zone
			mu.Lock()
			liveZone = z
			mu.Unlock()
			r := storage.Record{Collection: z.Collection, Location: z.Location, ID: "live-after-lost-ack", Metrics: []float64{7}}
			out, err := target.Handle(ctx, Request{Kind: "write", RequestID: "live-after-lost-ack", Record: &r})
			if err != nil || !out.AppliedLocally {
				return fmt.Errorf("receiver refused live write after durable install: %v", err)
			}
			return fmt.Errorf("injected lost install-zone ACK")
		}
		return nil
	}

	// Attempt 1 fails right after FreezeZones of lot 1.
	if err := target.Join(ctx); err == nil {
		t.Fatal("expected injected stage failure")
	}
	// Attempt 2 must finish the already-frozen lot first, then hits lost install ACK.
	checkResumed.Store(true)
	if err := target.Join(ctx); err == nil {
		t.Fatal("expected injected lost install-zone ACK")
	}
	mu.Lock()
	resumed := firstResumedHasFrozen
	lz := liveZone
	mu.Unlock()
	if !resumed {
		t.Fatal("retry did not finish the already-frozen lot first")
	}
	// Attempt 3 replays the lost install proof and completes consolidation.
	if err := target.Join(ctx); err != nil {
		t.Fatal(err)
	}
	rows, err := target.Query(ctx)
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	for _, snap := range rows {
		if snap.Zone == lz {
			for _, r := range snap.Records {
				if r.ID == "live-after-lost-ack" {
					seen++
				}
			}
		}
	}
	if seen != 1 {
		t.Fatalf("live write after lost install-zone ACK seen %d times, want 1", seen)
	}
}

// A child zone born while its parent is being copied forces a rebuild and flips
// before its parent (ZONE-2) without stalling or skipping pre-freeze passes.
func TestGranularNewbornChildDuringParentCopyFlipsBeforeParent(t *testing.T) {
	t.Parallel()
	net, nodes := meshFixture(t, 2)
	source, target := nodes[0], nodes[1]
	ctx := context.Background()
	parent := storage.Record{Collection: "Demo000000000000", Location: "a", ID: "p"}
	child1 := storage.Record{Collection: "Demo000000000000", Location: "aa", ID: "c1"}
	pz, _ := tree.NewZoneKey(parent.Collection, parent.Location)
	target.VNode.ID = pz.ID
	for i, r := range []storage.Record{parent, child1} {
		if _, err := source.Handle(ctx, Request{Kind: "write", RequestID: fmt.Sprintf("seed-%d", i), Record: &r}); err != nil {
			t.Fatal(err)
		}
	}
	var injected atomic.Bool
	var mu sync.Mutex
	var flipOrder []string
	net.after = func(request Request) error {
		if request.Kind == "preload" && request.Transfer != nil {
			for _, snap := range request.Transfer.Snapshots {
				if snap.Zone.Location == "a" && !injected.Swap(true) {
					child2 := storage.Record{Collection: "Demo000000000000", Location: "ab", ID: "c2"}
					if _, err := source.Handle(ctx, Request{Kind: "write", RequestID: "newborn-child", Record: &child2}); err != nil {
						return err
					}
				}
			}
		}
		if request.Kind == "install-zone" {
			mu.Lock()
			for _, zt := range request.ZoneTransfers {
				flipOrder = append(flipOrder, zt.Zone.Location)
			}
			mu.Unlock()
		}
		return nil
	}
	if err := target.Join(ctx); err != nil {
		t.Fatal(err)
	}
	if !injected.Load() {
		t.Fatal("newborn child was never injected during parent copy")
	}
	pos := map[string]int{}
	for i, loc := range flipOrder {
		pos[loc] = i
	}
	for _, child := range []string{"aa", "ab"} {
		if _, ok := pos[child]; !ok {
			t.Fatalf("child %s never installed: order=%v", child, flipOrder)
		}
		if pos[child] >= pos["a"] {
			t.Fatalf("parent flipped before child %s: order=%v", child, flipOrder)
		}
	}
}
