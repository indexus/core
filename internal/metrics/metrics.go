// Package metrics holds the process-wide counters an experiment reads from
// GET /metrics. One node runs per process, so the counters are global.
// Every update is one atomic add; nothing here takes a lock on a hot path.
package metrics

import (
	"math/bits"
	"sync"
	"sync/atomic"
	"time"
)

// Wire counts one direction of one mesh request kind. Knowledge* isolates the
// messages that carried a knowledge bundle, the control plane's share.
type Wire struct {
	Calls, Errors, RequestBytes, ResponseBytes, Nanos atomic.Int64
	KnowledgeCalls, KnowledgeBytes                    atomic.Int64
}

// Record adds one finished call.
func (w *Wire) Record(request, response int, took time.Duration, failed, knowledge bool) {
	w.Calls.Add(1)
	w.RequestBytes.Add(int64(request))
	w.ResponseBytes.Add(int64(response))
	w.Nanos.Add(int64(took))
	if failed {
		w.Errors.Add(1)
	}
	if knowledge {
		w.KnowledgeCalls.Add(1)
		w.KnowledgeBytes.Add(int64(request + response))
	}
}

func (w *Wire) snapshot() map[string]int64 {
	return map[string]int64{
		"calls": w.Calls.Load(), "errors": w.Errors.Load(),
		"request_bytes": w.RequestBytes.Load(), "response_bytes": w.ResponseBytes.Load(),
		"nanos": w.Nanos.Load(), "knowledge_calls": w.KnowledgeCalls.Load(), "knowledge_bytes": w.KnowledgeBytes.Load(),
	}
}

var (
	wireMu        sync.Mutex
	sent, handled = map[string]*Wire{}, map[string]*Wire{}
)

func wire(m map[string]*Wire, kind string) *Wire {
	if kind == "" {
		kind = "exchange"
	}
	wireMu.Lock()
	defer wireMu.Unlock()
	w := m[kind]
	if w == nil {
		w = &Wire{}
		m[kind] = w
	}
	return w
}

// Sent is the client side of mesh requests of one kind; Handled the server side.
func Sent(kind string) *Wire    { return wire(sent, kind) }
func Handled(kind string) *Wire { return wire(handled, kind) }

// Histogram has power-of-two microsecond buckets: bucket i counts durations
// in [2^(i-1), 2^i) µs, bucket 0 everything under 1 µs.
type Histogram struct{ buckets [40]atomic.Int64 }

func (h *Histogram) Observe(d time.Duration) {
	us := uint64(d / time.Microsecond)
	i := bits.Len64(us)
	if i >= len(h.buckets) {
		i = len(h.buckets) - 1
	}
	h.buckets[i].Add(1)
}

func (h *Histogram) snapshot() []int64 {
	out := make([]int64, len(h.buckets))
	last := 0
	for i := range h.buckets {
		if out[i] = h.buckets[i].Load(); out[i] != 0 {
			last = i + 1
		}
	}
	return out[:last]
}

// Writes are client writes as the node that received them sees them.
// Hops counts, at the applying node, how many relays a write took.
var Writes struct {
	Received, Acknowledged, Refused, Relayed atomic.Int64
	Latency                                  Histogram
	// Handler is the whole client write request at the entry node, from
	// the handler's start (scope check, JSON decode) to its response.
	Handler Histogram
	// AcceptKnowledge is the time spent in acceptKnowledge before handling a
	// write RPC (measuring control-plane coupling on the write path).
	AcceptKnowledge Histogram
	Hops            [8]atomic.Int64
}

// Gossip is the anti-entropy loop. Gauges hold the last observed value.
var Gossip struct {
	Rounds, Partners, KnownVNodes, KnowledgeBytes                                   atomic.Int64
	DeltaPackets, FullPackets, ReferencePackets, DeltaBaseMisses, CoverageEvictions atomic.Int64
	RoundNanos                                                                      atomic.Int64
	// CarryWait tracks time callers spent waiting in carryFull behind another
	// call carrying the same knowledge bundle to a peer; CarryTimeouts counts
	// waits that hit knowledgeCarryWait. AsyncSyncs counts deduplicated
	// background exchange RPCs triggered by writes decoupled from Knowledge.
	CarryWait         Histogram
	CarryTimeouts     atomic.Int64
	AsyncSyncs        atomic.Int64
	AsyncSyncDropped  atomic.Int64 // hints dropped at the per-service worker limit
	AsyncSyncFailures atomic.Int64 // failed background exchange attempts
	Version           atomic.Value // string
}

// Handoffs are completed transfers of authority this node gave or took.
var Handoffs struct {
	Given, Taken, Folds, FoldsAborted atomic.Int64
	// Busy counts joiners answered "busy" by a donor serving another one.
	Busy atomic.Int64
	// InstallToFirstWrite measures the time from install-zone committing a
	// zone on a receiver to the first local write applied on that zone.
	// This includes arrival delay; it excludes replication and response delivery.
	InstallToFirstWrite Histogram
	// Per-attempt timings, not an availability bound across lost ACKs/retries.
	// Call includes pre-fence queueing and the donor's final ACK commit.
	CutoverCall, CutoverFailed Histogram
	// Begins after FreezeZones returns and ends at a successful install reply.
	// It excludes source freeze preparation and all unsuccessful attempts.
	FreezeReturnToInstallACK Histogram
}

// firstWrite is the process age, in nanoseconds, at its first applied
// write: for a spawned vnode, how long until it relieved anyone.
var firstWrite atomic.Int64

// FirstWriteApplied records the first applied write and reports whether
// this was it.
func FirstWriteApplied() bool {
	return firstWrite.CompareAndSwap(0, max(1, int64(time.Since(started))))
}

// FirstWriteAfter is the process age at its first applied write, 0 before.
func FirstWriteAfter() time.Duration { return time.Duration(firstWrite.Load()) }

// open tracks donor handoff operations in flight, for the sentinel's
// "handoff open too long" and "operation restarted" rules. Handoffs are rare
// events: a mutex per start and end is fine.
var open = struct {
	sync.Mutex
	since  map[string]time.Time
	starts map[string]int
	target map[string]string
	phase  map[string]handoffPhase
}{since: map[string]time.Time{}, starts: map[string]int{}, target: map[string]string{}, phase: map[string]handoffPhase{}}

type handoffPhase struct {
	name    string
	since   time.Time
	running bool
}

// HandoffPhase names the step currently waiting, independently of /metrics
// response time. It stores no payload or unbounded per-zone state.
func HandoffPhase(operation, name string) {
	open.Lock()
	defer open.Unlock()
	if _, ok := open.since[operation]; !ok {
		return
	}
	open.phase[operation] = handoffPhase{name, time.Now(), true}
}

// HandoffStarted records an attempt of operation towards target (a vnode
// name) and returns its number.
func HandoffStarted(operation, target string) int {
	open.Lock()
	defer open.Unlock()
	if _, ok := open.since[operation]; !ok {
		open.since[operation] = time.Now()
	}
	open.target[operation] = target
	open.phase[operation] = handoffPhase{"begin", time.Now(), true}
	open.starts[operation]++
	if len(open.starts) > 4096 { // bound memory on a long-lived node
		for k := range open.starts {
			if _, running := open.since[k]; !running {
				delete(open.starts, k)
			}
		}
	}
	return open.starts[operation]
}

// HandoffEnded records the end of an attempt; done means the operation is
// finished and will not run again.
func HandoffEnded(operation string, done bool) {
	open.Lock()
	defer open.Unlock()
	phase := open.phase[operation]
	phase.running = false
	open.phase[operation] = phase
	if done {
		delete(open.phase, operation)
		delete(open.since, operation)
		delete(open.starts, operation)
		delete(open.target, operation)
	}
}

func openSnapshot() map[string]any {
	open.Lock()
	defer open.Unlock()
	oldest, attempts := 0.0, 0
	var list []map[string]any
	for op, t := range open.since {
		oldest = max(oldest, time.Since(t).Seconds())
		attempts = max(attempts, open.starts[op])
		if len(list) < 32 { // for the dashboard: who is giving to whom
			phase := open.phase[op]
			list = append(list, map[string]any{"phase": phase.name, "phase_seconds": time.Since(phase.since).Seconds(), "running": phase.running, "op": op, "target": open.target[op], "seconds": time.Since(t).Seconds(), "attempts": open.starts[op]})
		}
	}
	return map[string]any{"count": len(open.since), "oldest_seconds": oldest, "max_attempts": attempts, "list": list}
}

// Transport counts mesh requests by the protocol that carried them.
var Transport struct {
	HTTP3, TCP, Fallbacks atomic.Int64
}

// Replication tracks convergent replication health and degraded-mode activity.
var Replication struct {
	LagSeq, ShadowBytes             atomic.Int64
	AcksReplicated, AcksLocal       atomic.Int64
	FallbackWrites, FallbackRepairs atomic.Int64
	DegradedReads                   atomic.Int64
}

var started = time.Now()

// Snapshot is the /metrics document.
func Snapshot() map[string]any {
	wireMu.Lock()
	out, in := map[string]any{}, map[string]any{}
	for k, w := range sent {
		out[k] = w.snapshot()
	}
	for k, w := range handled {
		in[k] = w.snapshot()
	}
	wireMu.Unlock()
	hops := make([]int64, len(Writes.Hops))
	for i := range hops {
		hops[i] = Writes.Hops[i].Load()
	}
	version, _ := Gossip.Version.Load().(string)
	return map[string]any{
		"uptime_seconds": time.Since(started).Seconds(),
		"mesh_sent":      out,
		"mesh_handled":   in,
		"writes": map[string]any{
			"received": Writes.Received.Load(), "acknowledged": Writes.Acknowledged.Load(),
			"refused": Writes.Refused.Load(), "relayed": Writes.Relayed.Load(),
			"latency_us_log2": Writes.Latency.snapshot(), "handler_us_log2": Writes.Handler.snapshot(),
			"accept_knowledge_us_log2": Writes.AcceptKnowledge.snapshot(), "hops": hops,
		},
		"gossip": map[string]any{
			"rounds": Gossip.Rounds.Load(), "partners": Gossip.Partners.Load(),
			"delta_packets": Gossip.DeltaPackets.Load(), "full_packets": Gossip.FullPackets.Load(), "reference_packets": Gossip.ReferencePackets.Load(), "delta_base_misses": Gossip.DeltaBaseMisses.Load(), "coverage_evictions": Gossip.CoverageEvictions.Load(),
			"known_vnodes": Gossip.KnownVNodes.Load(), "knowledge_bytes": Gossip.KnowledgeBytes.Load(),
			"round_nanos": Gossip.RoundNanos.Load(), "version": version,
			"carry_wait_us_log2":  Gossip.CarryWait.snapshot(),
			"carry_timeouts":      Gossip.CarryTimeouts.Load(),
			"async_syncs":         Gossip.AsyncSyncs.Load(),
			"async_sync_dropped":  Gossip.AsyncSyncDropped.Load(),
			"async_sync_failures": Gossip.AsyncSyncFailures.Load(),
		},
		"transport": map[string]any{
			"http3": Transport.HTTP3.Load(), "tcp": Transport.TCP.Load(), "fallbacks": Transport.Fallbacks.Load(),
		},
		"handoffs": map[string]any{
			"given": Handoffs.Given.Load(), "taken": Handoffs.Taken.Load(),
			"folds": Handoffs.Folds.Load(), "folds_aborted": Handoffs.FoldsAborted.Load(),
			"busy": Handoffs.Busy.Load(), "open": openSnapshot(),
			"install_to_first_write_us_log2":       Handoffs.InstallToFirstWrite.snapshot(),
			"cutover_call_us_log2":                 Handoffs.CutoverCall.snapshot(),
			"cutover_failed_us_log2":               Handoffs.CutoverFailed.snapshot(),
			"freeze_return_to_install_ack_us_log2": Handoffs.FreezeReturnToInstallACK.snapshot(),
		},
		"replication": map[string]any{
			"lag_seq":          Replication.LagSeq.Load(),
			"shadow_bytes":     Replication.ShadowBytes.Load(),
			"acks_replicated":  Replication.AcksReplicated.Load(),
			"acks_local":       Replication.AcksLocal.Load(),
			"fallback_writes":  Replication.FallbackWrites.Load(),
			"fallback_repairs": Replication.FallbackRepairs.Load(),
			"degraded_reads":   Replication.DegradedReads.Load(),
		},
		"first_write_after_s": FirstWriteAfter().Seconds(),
	}
}
