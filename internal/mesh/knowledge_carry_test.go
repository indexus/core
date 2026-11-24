package mesh

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/metrics"
	"github.com/indexus/go-indexus-core/internal/storage"
)

// slowFullTransport counts calls that carry the full bundle and makes them
// slow, as a large bundle is on a real link.
type slowFullTransport struct {
	net       *network
	full      atomic.Int64
	writeFull atomic.Int64
	delay     time.Duration
}

func (t *slowFullTransport) Exchange(ctx context.Context, host string, in Request) (Response, error) {
	if in.Knowledge != nil {
		t.full.Add(1)
		if in.Kind == "write" {
			t.writeFull.Add(1)
		}
		d := t.delay
		if d == 0 {
			d = 50 * time.Millisecond
		}
		time.Sleep(d)
	}
	return t.net.Exchange(ctx, host, in)
}

// REM-121: after a topology change, concurrent writes to one peer carry no
// knowledge themselves and trigger at most one deduplicated background
// exchange carrying the full bundle.
func TestKnowledgeCarriedOncePerPeerUnderConcurrentCalls(t *testing.T) {
	t.Parallel()
	net, nodes := meshFixture(t, 2)
	sender, receiver := nodes[1], nodes[0]
	wire := &slowFullTransport{net: net}
	sender.Peers = wire
	const writers = 32
	start := make(chan struct{})
	failures := make(chan error, writers)
	var wait sync.WaitGroup
	for i := range writers {
		wait.Add(1)
		go func(i int) {
			defer wait.Done()
			<-start
			out, err := sender.call(context.Background(), receiver.Self.Host, knowledgeWrite(fmt.Sprint(i)))
			if err == nil && !out.Applied {
				err = fmt.Errorf("writer %d not applied", i)
			}
			if err != nil {
				failures <- err
			}
		}(i)
	}
	close(start)
	wait.Wait()
	close(failures)
	for err := range failures {
		t.Error(err)
	}
	sender.knowledge.waitSync()
	knowledgeAssertRows(t, receiver, writers)
	if n := wire.writeFull.Load(); n != 0 {
		t.Fatalf("%d write calls carried Knowledge, want 0", n)
	}
	if n := wire.full.Load(); n != 1 {
		t.Fatalf("%d concurrent calls carried the full bundle, want 1", n)
	}
}

// Concurrent control RPCs (like exchange) still share carryFull so only one
// carries the full bundle while followers send references.
func TestKnowledgeCarriedOncePerPeerUnderConcurrentExchanges(t *testing.T) {
	t.Parallel()
	net, nodes := meshFixture(t, 2)
	sender, receiver := nodes[1], nodes[0]
	wire := &slowFullTransport{net: net}
	sender.Peers = wire
	const callers = 16
	start := make(chan struct{})
	failures := make(chan error, callers)
	var wait sync.WaitGroup
	for range callers {
		wait.Add(1)
		go func() {
			defer wait.Done()
			<-start
			if _, err := sender.call(context.Background(), receiver.Self.Host, Request{Kind: "exchange"}); err != nil {
				failures <- err
			}
		}()
	}
	close(start)
	wait.Wait()
	close(failures)
	for err := range failures {
		t.Error(err)
	}
	if n := wire.full.Load(); n != 1 {
		t.Fatalf("%d concurrent exchanges carried the full bundle, want 1", n)
	}
}

// Decoupling invariant: a slow control RPC (such as stage-zone or exchange)
// holding carryFull for a peer must never stall concurrent writes to that peer.
func TestWritesDoNotBlockBehindSlowKnowledgeCarrier(t *testing.T) {
	t.Parallel()
	net, nodes := meshFixture(t, 2)
	sender, receiver := nodes[1], nodes[0]
	carrierStarted := make(chan struct{})
	releaseCarrier := make(chan struct{})
	var writesCarried atomic.Int64
	sender.Peers = transportFunc(func(ctx context.Context, host string, in Request) (Response, error) {
		if in.Kind == "write" && in.Knowledge != nil {
			writesCarried.Add(1)
		}
		if in.Kind == "exchange" && in.Knowledge != nil {
			select {
			case <-carrierStarted:
			default:
				close(carrierStarted)
			}
			<-releaseCarrier
		}
		return net.Exchange(ctx, host, in)
	})
	// Launch a slow carrier holding carryFull for receiver.
	carrierDone := make(chan error, 1)
	go func() {
		_, err := sender.call(context.Background(), receiver.Self.Host, Request{Kind: "exchange"})
		carrierDone <- err
	}()
	<-carrierStarted

	// While the carrier is stalled, 32 writes must complete immediately without
	// waiting on carryFull (whose timeout is 2s) and without carrying Knowledge.
	started := time.Now()
	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for i := range 32 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			out, err := sender.call(context.Background(), receiver.Self.Host, knowledgeWrite(fmt.Sprintf("fast-%d", i)))
			if err == nil && !out.Applied {
				err = fmt.Errorf("write %d not applied", i)
			}
			if err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(started)
	close(releaseCarrier)
	if err := <-carrierDone; err != nil {
		t.Fatal(err)
	}
	sender.knowledge.waitSync()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if writesCarried.Load() != 0 {
		t.Fatalf("%d writes carried Knowledge, want 0", writesCarried.Load())
	}
	if elapsed >= 500*time.Millisecond {
		t.Fatalf("writes stalled behind slow knowledge carrier: took %s", elapsed)
	}
	knowledgeAssertRows(t, receiver, 32)
}

type transportFunc func(context.Context, string, Request) (Response, error)

func (f transportFunc) Exchange(ctx context.Context, host string, in Request) (Response, error) {
	return f(ctx, host, in)
}

// Relayed writes (Hops > 0) carry zero Knowledge in both request and response,
// flag KnowledgeStale when the receiver is ahead, and trigger a deduplicated
// async exchange so both peers converge to the same KnowledgeVersion.
func TestRelayedWriteCarriesNoKnowledgeAndSyncsAsync(t *testing.T) {
	t.Parallel()
	_, source, target := streamFixture(t, 16)
	ctx := context.Background()
	if err := target.Join(ctx); err != nil {
		t.Fatal(err)
	}
	// Find a record owned by target.
	var targetRec storage.Record
	found := false
	for i := range 16 {
		rec := storage.Record{Collection: fmt.Sprintf("collection-%05d", i), Location: "aa", ID: "relayed-check"}
		if h, err := target.WriteTarget(rec); err == nil && h == target.Self {
			targetRec = rec
			found = true
			break
		}
	}
	if !found {
		t.Fatal("no zone owned by target after Join")
	}
	// Clear source's cached peer ack and advance target's knowledge version is
	// not needed: forgetting source's peer version already guarantees both
	// !peerHas and (with a mismatched KnownKnowledge) KnowledgeStale.
	source.knowledge.acknowledge(target.Self.Host, causal.Digest{})
	var mu sync.Mutex
	var writeReqs []Request
	var writeResps []Response
	var exchanges int
	basePeers := source.Peers
	source.Peers = transportFunc(func(ctx context.Context, host string, in Request) (Response, error) {
		out, err := basePeers.Exchange(ctx, host, in)
		mu.Lock()
		if in.Kind == "write" {
			writeReqs = append(writeReqs, in)
			writeResps = append(writeResps, out)
		} else if in.Kind == "exchange" {
			exchanges++
		}
		mu.Unlock()
		return out, err
	})
	out, err := source.call(ctx, target.Self.Host, Request{Kind: "write", Hops: 1, RequestID: "relayed-1", Record: &targetRec})
	if err != nil || !out.Applied || out.AppliedBy != target.Self {
		t.Fatalf("relayed write failed: out=%+v err=%v", out, err)
	}
	source.knowledge.waitSync()
	mu.Lock()
	defer mu.Unlock()
	if len(writeReqs) != 1 || writeReqs[0].Knowledge != nil || writeReqs[0].KnowledgeVersion != (causal.Digest{}) {
		t.Fatalf("relayed write request carried knowledge: %+v", writeReqs)
	}
	if len(writeResps) != 1 || writeResps[0].Knowledge.Genesis.Cluster != "" || writeResps[0].KnowledgeVersion != (causal.Digest{}) {
		t.Fatalf("relayed write response carried knowledge: %+v", writeResps)
	}
	if exchanges != 1 {
		t.Fatalf("expected 1 async exchange sync, got %d", exchanges)
	}
	sv, err := source.KnowledgeVersion()
	if err != nil {
		t.Fatal(err)
	}
	tv, err := target.KnowledgeVersion()
	if err != nil {
		t.Fatal(err)
	}
	if sv != tv || !source.knowledge.peerHas(target.Self.Host, sv) {
		t.Fatalf("peers did not converge after async sync: source=%x target=%x peerHas=%v", sv[:6], tv[:6], source.knowledge.peerHas(target.Self.Host, sv))
	}
}

func histCount(buckets []int64) int64 {
	var total int64
	for _, n := range buckets {
		total += n
	}
	return total
}

// Verify the 3 observability metrics (CarryWait/CarryTimeouts, AcceptKnowledge
// on writes, InstallToFirstWrite) record observations and appear in /metrics.
func TestKnowledgeAndHandoffObservabilityMetrics(t *testing.T) {
	beforeSnap := metrics.Snapshot()
	beforeCarry := histCount(beforeSnap["gossip"].(map[string]any)["carry_wait_us_log2"].([]int64))
	beforeTimeouts := beforeSnap["gossip"].(map[string]any)["carry_timeouts"].(int64)
	beforeAsync := beforeSnap["gossip"].(map[string]any)["async_syncs"].(int64)
	beforeAccept := histCount(beforeSnap["writes"].(map[string]any)["accept_knowledge_us_log2"].([]int64))
	beforeInstall := histCount(beforeSnap["handoffs"].(map[string]any)["install_to_first_write_us_log2"].([]int64))

	// 1. Trigger a carryFull timeout to observe CarryWait & CarryTimeouts.
	w := knowledgeWire{carryWait: 10 * time.Millisecond}
	v := [32]byte{9}
	done, _ := w.carryFull(context.Background(), "metric-peer", v)
	fd, _ := w.carryFull(context.Background(), "metric-peer", v)
	fd()
	done()

	// 2. Run a real split + first write to a newly installed zone on target,
	//    plus a decoupled write from source triggering AsyncSyncs.
	_, source, target := streamFixture(t, 16)
	ctx := context.Background()
	if err := target.Join(ctx); err != nil {
		t.Fatal(err)
	}
	source.knowledge.acknowledge(target.Self.Host, causal.Digest{})
	wroteTarget := false
	for i := range 16 {
		rec := storage.Record{Collection: fmt.Sprintf("collection-%05d", i), Location: "aa", ID: "metric-first"}
		if h, err := target.WriteTarget(rec); err == nil && h == target.Self {
			if _, err := source.call(ctx, target.Self.Host, Request{Kind: "write", Hops: 1, RequestID: fmt.Sprintf("m-%d", i), Record: &rec}); err != nil {
				t.Fatal(err)
			}
			wroteTarget = true
			break
		}
	}
	if !wroteTarget {
		t.Fatal("no target-owned zone found")
	}
	source.knowledge.waitSync()

	afterSnap := metrics.Snapshot()
	g := afterSnap["gossip"].(map[string]any)
	wr := afterSnap["writes"].(map[string]any)
	ho := afterSnap["handoffs"].(map[string]any)
	if histCount(g["carry_wait_us_log2"].([]int64)) <= beforeCarry {
		t.Fatal("gossip.carry_wait_us_log2 did not record carryFull wait")
	}
	if g["carry_timeouts"].(int64) <= beforeTimeouts {
		t.Fatal("gossip.carry_timeouts did not increment")
	}
	if g["async_syncs"].(int64) <= beforeAsync {
		t.Fatal("gossip.async_syncs did not increment")
	}
	if histCount(wr["accept_knowledge_us_log2"].([]int64)) <= beforeAccept {
		t.Fatal("writes.accept_knowledge_us_log2 did not record write acceptKnowledge")
	}
	if histCount(ho["install_to_first_write_us_log2"].([]int64)) <= beforeInstall {
		t.Fatal("handoffs.install_to_first_write_us_log2 did not record first write after install-zone")
	}
}

// A follower does not wait forever behind a slow carrier.
func TestKnowledgeCarrierWaitIsBounded(t *testing.T) {
	t.Parallel()
	w := knowledgeWire{carryWait: 20 * time.Millisecond}
	version := [32]byte{1}
	done, full := w.carryFull(context.Background(), "peer", version)
	if !full {
		t.Fatal("first call must carry the bundle")
	}
	defer done()
	started := time.Now()
	followerDone, followerFull := w.carryFull(context.Background(), "peer", version)
	followerDone()
	if !followerFull {
		t.Fatal("a follower behind a slow carrier must send the bundle itself")
	}
	if waited := time.Since(started); waited > time.Second {
		t.Fatalf("follower waited %s", waited)
	}
}

func histQuantileUs(buckets []int64, q float64) int64 {
	total := histCount(buckets)
	if total == 0 {
		return 0
	}
	target := int64(float64(total) * q)
	if target < 1 {
		target = 1
	}
	var acc int64
	for i, n := range buckets {
		acc += n
		if acc >= target {
			if i == 0 {
				return 1
			}
			return int64(1) << (i - 1)
		}
	}
	return 0
}

// Live split measurement: continuous writes hitting the donor while a joiner
// takes half the zones and stage-zone has realistic 120ms network/disk latency.
// Verifies zero Knowledge bytes on write RPCs, low write p99, and convergence.
func TestKnowledgeDecouplingLiveSplitMeasurement(t *testing.T) {
	beforeTimeouts := metrics.Gossip.CarryTimeouts.Load()
	_, source, target := streamFixture(t, 128)
	ctx := context.Background()
	var writeReqs, writeReqKnow, writeRespKnow, exchangeReqs atomic.Int64
	wrap := func(base Transport) Transport {
		return transportFunc(func(ctx context.Context, host string, in Request) (Response, error) {
			if in.Kind == "stage-zone" {
				time.Sleep(120 * time.Millisecond)
			}
			if in.Kind == "write" {
				writeReqs.Add(1)
				if in.Knowledge != nil {
					writeReqKnow.Add(1)
				}
			} else if in.Kind == "exchange" {
				exchangeReqs.Add(1)
			}
			out, err := base.Exchange(ctx, host, in)
			if in.Kind == "write" && out.Knowledge.Genesis.Cluster != "" {
				writeRespKnow.Add(1)
			}
			return out, err
		})
	}
	source.Peers = wrap(source.Peers)
	target.Peers = wrap(target.Peers)

	stop := make(chan struct{})
	var latMu sync.Mutex
	var latencies []time.Duration
	var writeOK, writeErr atomic.Int64
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				rec := storage.Record{
					Collection: fmt.Sprintf("collection-%05d", (w*17+i)%128),
					Location:   "aa",
					ID:         fmt.Sprintf("live-%d-%d", w, i),
					Metrics:    []float64{1},
				}
				t0 := time.Now()
				_, err := source.Handle(ctx, Request{Kind: "write", RequestID: rec.ID, Record: &rec})
				d := time.Since(t0)
				if err != nil {
					writeErr.Add(1)
				} else {
					writeOK.Add(1)
					latMu.Lock()
					latencies = append(latencies, d)
					latMu.Unlock()
				}
			}
		}(w)
	}
	if err := target.Join(ctx); err != nil {
		close(stop)
		wg.Wait()
		t.Fatal(err)
	}
	// Keep writing briefly after Join completes so newly installed zones take relayed writes.
	time.Sleep(150 * time.Millisecond)
	close(stop)
	wg.Wait()
	source.knowledge.waitSync()
	target.knowledge.waitSync()

	if writeReqKnow.Load() != 0 || writeRespKnow.Load() != 0 {
		t.Fatalf("relayed writes carried Knowledge: req=%d resp=%d", writeReqKnow.Load(), writeRespKnow.Load())
	}
	if writeOK.Load() == 0 {
		t.Fatal("no writes succeeded during live split")
	}
	// Sort latencies to compute p50/p99/max.
	for i := 1; i < len(latencies); i++ {
		for j := i; j > 0 && latencies[j-1] > latencies[j]; j-- {
			latencies[j-1], latencies[j] = latencies[j], latencies[j-1]
		}
	}
	p50 := latencies[len(latencies)/2]
	p99 := latencies[(len(latencies)*99)/100]
	maxLat := latencies[len(latencies)-1]
	snap := metrics.Snapshot()
	g := snap["gossip"].(map[string]any)
	wr := snap["writes"].(map[string]any)
	ho := snap["handoffs"].(map[string]any)
	t.Logf("live-split: ok=%d err=%d relayed_rpcs=%d write_req_knowledge=%d write_resp_knowledge=%d async_exchanges=%d | write p50=%s p99=%s max=%s | accept_knowledge p99=%dus carry_timeouts=%d install_to_first_write p50=%dus p99=%dus",
		writeOK.Load(), writeErr.Load(), writeReqs.Load(), writeReqKnow.Load(), writeRespKnow.Load(), exchangeReqs.Load(),
		p50, p99, maxLat,
		histQuantileUs(wr["accept_knowledge_us_log2"].([]int64), 0.99),
		g["carry_timeouts"].(int64)-beforeTimeouts,
		histQuantileUs(ho["install_to_first_write_us_log2"].([]int64), 0.50),
		histQuantileUs(ho["install_to_first_write_us_log2"].([]int64), 0.99),
	)
	if p99 >= 1500*time.Millisecond {
		t.Fatalf("write p99 stalled during split with slow stage-zone: %s", p99)
	}
	sv, _ := source.KnowledgeVersion()
	tv, _ := target.KnowledgeVersion()
	if sv != tv {
		t.Fatalf("nodes did not converge after live split: source=%x target=%x", sv[:6], tv[:6])
	}
}
