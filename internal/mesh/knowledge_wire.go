package mesh

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/metrics"
	"github.com/indexus/go-indexus-core/internal/storage"
)

const (
	knowledgePeerLimit    = 4096
	knowledgeReceiptLimit = 512
	knowledgeSyncLimit    = 8
)

// knowledgeWire remembers only validated immutable fact bundles. It never
// caches installation, fences, placement eligibility or permission to ACK.
// Eviction and process restart merely force another full bundle before dispatch.
type knowledgeWire struct {
	deltas   knowledgeDeltaCache
	mu       sync.Mutex
	store    *storage.Store
	build    sync.Mutex
	peers    knowledgePeers
	verified map[causal.Digest]struct{}
	receipts []causal.Digest
	stamp    causal.Digest
	frame    *knowledgeFrame
	carrying map[string]*carry
	// merging holds the bundles being merged: a request carrying one of them
	// waits for that merge instead of queueing its own on the store's write
	// lock (2026-11-20: 37 000 requests behind MergeCausal for a handful of
	// bundles, every relayed write stuck behind them).
	merging map[causal.Digest]*merge
	// syncing deduplicates background exchange RPCs triggered by writes that
	// are decoupled from synchronous Knowledge carry.
	syncing   map[string]*knowledgeSync
	carryWait time.Duration
	closed    bool
	syncCtx   context.Context
	syncStop  context.CancelFunc
	syncWg    sync.WaitGroup
}

type knowledgeSync struct {
	pending bool
}

const knowledgeAsyncSyncTimeout = 5 * time.Second

func (w *knowledgeWire) close() {
	w.mu.Lock()
	w.closed = true
	stop := w.syncStop
	w.syncStop = nil
	w.mu.Unlock()
	if stop != nil {
		stop()
	}
	w.syncWg.Wait()
}

func (w *knowledgeWire) waitSync() {
	w.syncWg.Wait()
}

// merge is one merge of a bundle in progress; done closes when err is set.
type merge struct {
	done chan struct{}
	err  error
}

// mergeOnce runs fn for version unless a merge of that version is in
// progress, whose result it waits for and returns.
func (w *knowledgeWire) mergeOnce(ctx context.Context, version causal.Digest, fn func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.mu.Lock()
	if m, ok := w.merging[version]; ok {
		w.mu.Unlock()
		select {
		case <-m.done:
			return m.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if w.merging == nil {
		w.merging = map[causal.Digest]*merge{}
	}
	m := &merge{done: make(chan struct{})}
	w.merging[version] = m
	w.mu.Unlock()
	m.err = fn()
	w.mu.Lock()
	delete(w.merging, version)
	w.mu.Unlock()
	close(m.done)
	return m.err
}

// carry is one call taking a full bundle to a peer.
type carry struct {
	version causal.Digest
	done    chan struct{}
}

// knowledgeCarryWait bounds how long a call waits for another call to carry
// the same bundle to the same peer before sending it itself.
var knowledgeCarryWait = 2 * time.Second

// A service and its durable store share one lifetime. Reusing a service with
// another store must never reuse receipts or encoded facts from the old disk.
func (w *knowledgeWire) bind(store *storage.Store) error {
	if store == nil {
		return storage.ErrNotReady
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.store != nil && w.store != store {
		return causal.ErrConflict
	}
	w.store = store
	return nil
}

type knowledgeFrame struct {
	indexOnce sync.Once
	index     *knowledgeCoverage
	version   causal.Digest
	bytes     int
	knowledge Knowledge
}

func makeKnowledgeFrame(k Knowledge) (*knowledgeFrame, error) {
	k.Delta = k.Delta.Clone()
	raw, err := json.Marshal(k)
	if err != nil {
		return nil, err
	}
	version := causal.Digest(sha256.Sum256(raw))
	return &knowledgeFrame{version: version, knowledge: k, bytes: len(raw)}, nil
}

// knowledgeBundleWarn is the bundle size, far above O(vnodes), past which the
// size of each kind of fact is logged, once per frame: a rare event.
const knowledgeBundleWarn = 1 << 20

func logBundleParts(version causal.Digest, k Knowledge, total int) {
	size := func(v any) int {
		raw, _ := json.Marshal(v)
		return len(raw)
	}
	d := k.Delta
	slog.Warn("knowledge bundle above 1 MB", "version", hex.EncodeToString(version[:6]), "bytes", total,
		"intents", len(d.Intents), "intent_bytes", size(d.Intents),
		"placements", len(d.Placements), "placement_bytes", size(d.Placements),
		"activations", len(d.Activations), "activation_bytes", size(d.Activations),
		"certificates", len(d.Certificates), "certificate_bytes", size(d.Certificates),
		"zone_transfers", len(d.ZoneTransfers), "zone_transfer_bytes", size(d.ZoneTransfers),
		"retirements", len(d.Retirements), "retirement_bytes", size(d.Retirements))
}

func (f *knowledgeFrame) copy() (Knowledge, error) {
	k := f.knowledge
	k.Delta = k.Delta.Clone()
	return k, nil
}
func (w *knowledgeWire) has(version causal.Digest) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, ok := w.verified[version]
	return ok
}
func (w *knowledgeWire) remember(version causal.Digest) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.verified == nil {
		w.verified = map[causal.Digest]struct{}{}
	}
	if _, ok := w.verified[version]; ok {
		return
	}
	if len(w.receipts) == knowledgeReceiptLimit {
		delete(w.verified, w.receipts[0])
		copy(w.receipts, w.receipts[1:])
		w.receipts = w.receipts[:len(w.receipts)-1]
	}
	w.verified[version] = struct{}{}
	w.receipts = append(w.receipts, version)
}

// knowledgePeers is a bounded performance hint; losing a cursor means resending
// facts, never losing authority or inferring a new one.
type knowledgePeers struct {
	mu          sync.Mutex
	versions    map[string]causal.Digest
	heads       map[string]causal.Digest
	incremental map[string]bool
	order       []string
}

func (p *knowledgePeers) get(host string) causal.Digest {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.versions[host]
}
func (p *knowledgePeers) put(host string, version causal.Digest) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.versions == nil {
		p.versions = map[string]causal.Digest{}
	}
	if _, ok := p.versions[host]; !ok {
		if len(p.order) == knowledgePeerLimit {
			delete(p.versions, p.order[0])
			delete(p.heads, p.order[0])
			delete(p.incremental, p.order[0])
			copy(p.order, p.order[1:])
			p.order = p.order[:len(p.order)-1]
		}
		p.order = append(p.order, host)
	}
	p.versions[host] = version
}
func (p *knowledgePeers) deltaHead(host string) (causal.Digest, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.heads[host], p.incremental[host]
}
func (p *knowledgePeers) deltaAck(host string, head causal.Digest, enabled bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.versions[host]; !ok {
		return
	}
	if p.heads == nil {
		p.heads = make(map[string]causal.Digest)
		p.incremental = make(map[string]bool)
	}
	p.heads[host], p.incremental[host] = head, enabled
}
func (w *knowledgeWire) peerHas(host string, version causal.Digest) bool {
	return w.peers.get(host) == version
}
func (w *knowledgeWire) acknowledge(host string, version causal.Digest) { w.peers.put(host, version) }

// carryFull says whether a call to host must carry the full bundle. Only one
// call at a time carries a given version to a peer: the others wait for it
// (REM-121: after a topology change, every concurrent write carried the whole
// bundle and the receiver spent its CPU decoding copies of it). A follower
// sends a reference once the peer acknowledged the version, and the full
// bundle itself if the carrier failed or is slower than knowledgeCarryWait.
// done must be called when the call has ended.
func (w *knowledgeWire) carryFull(ctx context.Context, host string, version causal.Digest) (done func(), full bool) {
	noop := func() {}
	waited := false
	for {
		if w.peerHas(host, version) {
			return noop, false
		}
		w.mu.Lock()
		c := w.carrying[host]
		if c == nil || c.version != version {
			if w.carrying == nil {
				w.carrying = map[string]*carry{}
			}
			c = &carry{version: version, done: make(chan struct{})}
			w.carrying[host] = c
			w.mu.Unlock()
			return func() {
				w.mu.Lock()
				if w.carrying[host] == c {
					delete(w.carrying, host)
				}
				w.mu.Unlock()
				close(c.done)
			}, true
		}
		w.mu.Unlock()
		if waited {
			return noop, true
		}
		wait := w.carryWait
		if wait <= 0 {
			wait = knowledgeCarryWait
		}
		waitStart := time.Now()
		timer := time.NewTimer(wait)
		select {
		case <-c.done:
		case <-timer.C:
			metrics.Gossip.CarryTimeouts.Add(1)
		case <-ctx.Done():
		}
		timer.Stop()
		metrics.Gossip.CarryWait.Observe(time.Since(waitStart))
		waited = true
	}
}

// KnowledgeVersion is a hint over the complete immutable fact bundle. Local
// callers can avoid allocating a reply they already know. It grants no rights.
func (s *Service) KnowledgeVersion() (causal.Digest, error) {
	f, err := s.knowledgeFrame(context.Background())
	if err != nil {
		return causal.Digest{}, err
	}
	return f.version, nil
}

// knowledgeFrame reuses encoded facts across ordinary data mutations and local
// handoff phases. FactsDigest covers all certified facts, not just membership.
func (s *Service) knowledgeFrame(ctx context.Context) (*knowledgeFrame, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.knowledge.bind(s.Store); err != nil {
		return nil, err
	}
	before, err := s.Store.CausalRouting()
	if err != nil {
		return nil, err
	}
	stamp := before.FactsDigest()
	// KNOW-FAST: every client write and every mesh reply asks for the frame.
	// Checking the cached one must not wait behind a rebuild, or every request
	// of the node queues on one lock (seen as hundreds of goroutines parked
	// here, with idle CPUs, under saturation). Only a rebuild serializes.
	if f := s.knowledge.cached(stamp); f != nil {
		return f, nil
	}
	// Background sync shutdown must not wait for an unrelated frame builder.
	for !s.knowledge.build.TryLock() {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
	defer s.knowledge.build.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if f := s.knowledge.cached(stamp); f != nil {
		return f, nil // built by the request we waited behind
	}
	k, err := s.Knowledge(nil)
	if err != nil {
		return nil, err
	}
	frame, err := makeKnowledgeFrame(k)
	if err != nil {
		return nil, err
	}
	after, err := s.Store.CausalRouting()
	if err != nil {
		return nil, err
	}
	metrics.Gossip.KnownVNodes.Store(int64(after.Current().Len()))
	metrics.Gossip.KnowledgeBytes.Store(int64(frame.bytes))
	metrics.Gossip.Version.Store(hex.EncodeToString(frame.version[:6]))
	if frame.bytes > knowledgeBundleWarn {
		logBundleParts(frame.version, frame.knowledge, frame.bytes)
	}

	// A concurrent metadata update may make this valid historical bundle stale.
	// Return it safely, but do not label it with another snapshot's cache key.
	if after.FactsDigest() == stamp {
		s.knowledge.mu.Lock()
		s.knowledge.stamp, s.knowledge.frame = stamp, frame
		s.knowledge.mu.Unlock()
	}
	return frame, nil
}

// cached returns the frame built for stamp, if it is the current one.
func (w *knowledgeWire) cached(stamp causal.Digest) *knowledgeFrame {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.frame != nil && w.stamp == stamp {
		return w.frame
	}
	return nil
}

// acceptKnowledge runs before any request action. A reference cache miss has
// no data-plane effects, so the sender can safely retry it with the full body.
func (s *Service) acceptKnowledge(ctx context.Context, r Request) (accepted causal.Digest, missing bool, err error) {
	if err := s.knowledge.bind(s.Store); err != nil {
		return accepted, false, err
	}
	if r.Knowledge != nil && r.KnowledgeVersion != (causal.Digest{}) && s.knowledge.has(r.KnowledgeVersion) {
		return r.KnowledgeVersion, false, nil // this exact bundle was verified and merged
	}
	if r.Knowledge == nil {
		if r.KnowledgeVersion == (causal.Digest{}) {
			return accepted, false, nil
		}
		if !s.knowledge.has(r.KnowledgeVersion) {
			return accepted, true, causal.ErrDependency
		}
		return r.KnowledgeVersion, false, nil
	}
	var base *knowledgeCoverage
	if r.KnowledgeBase != (causal.Digest{}) {
		if !r.KnowledgeDeltas || r.KnowledgeVersion == (causal.Digest{}) {
			return accepted, false, causal.ErrConflict
		}
		base = s.knowledge.deltas.get(r.KnowledgeBase)
		if base == nil {
			metrics.Gossip.DeltaBaseMisses.Add(1)
			return accepted, true, causal.ErrDependency
		}
		if base.identity != knowledgeIdentity(*r.Knowledge) {
			return accepted, false, causal.ErrConflict
		}
	}
	frame, err := makeKnowledgeFrame(*r.Knowledge)
	if err != nil {
		return accepted, false, err
	}
	if base != nil {
		frame.version = knowledgeDeltaVersion(r.KnowledgeBase, *r.Knowledge)
	}
	if r.KnowledgeVersion != (causal.Digest{}) && r.KnowledgeVersion != frame.version {
		return accepted, false, causal.ErrConflict
	}

	if !s.knowledge.has(frame.version) {
		err := s.knowledge.mergeOnce(ctx, frame.version, func() error {
			if s.knowledge.has(frame.version) {
				return nil
			}
			if err := s.merge(r.Knowledge); err != nil {
				return err
			}
			_, coverage := knowledgeDifference(*r.Knowledge, base)
			s.knowledge.deltas.put(frame.version, coverage)
			s.knowledge.remember(frame.version)
			return nil
		})
		if err != nil {
			return accepted, base != nil && errors.Is(err, causal.ErrDependency), err
		}
	}
	return frame.version, false, nil
}
func (s *Service) respondKnowledge(ctx context.Context, known causal.Digest) (Knowledge, causal.Digest, error) {
	frame, err := s.knowledgeFrame(ctx)
	if err != nil {
		return Knowledge{}, causal.Digest{}, err
	}
	if frame.version == known {
		return Knowledge{}, frame.version, nil
	}
	k, err := frame.copy()
	return k, frame.version, err
}

// hasKnowledge distinguishes a metadata-bearing server reply from an empty
// transport failure. A reference counts too; callers must validate it through
// mergeKnowledgeResponse before relying on the associated refusal.
func (r Response) hasKnowledge() bool {
	return r.Knowledge.Genesis.Cluster != "" || r.KnowledgeVersion != (causal.Digest{})
}

// mergeKnowledgeResponse distinguishes a verified reference from an empty
// transport reply. A peer's hash alone cannot establish or refresh a view.
//
// seen, when set, names bundles already verified and merged here: one of
// those needs neither re-encoding to check its version nor merging again.
func mergeKnowledgeResponse(out Response, known causal.Digest, merge func(Knowledge) error, seen func(causal.Digest) bool) error {
	if out.Knowledge.Genesis.Cluster != "" {
		if out.KnowledgeVersion != (causal.Digest{}) {
			if seen != nil && seen(out.KnowledgeVersion) {
				return nil
			}
			frame, err := makeKnowledgeFrame(out.Knowledge)
			if err != nil {
				return err
			}
			if frame.version != out.KnowledgeVersion {
				return causal.ErrConflict
			}
		}
		return merge(out.Knowledge)
	}
	if out.KnowledgeVersion != (causal.Digest{}) && out.KnowledgeVersion != known {
		return causal.ErrDependency
	}
	return nil
}
func (s *Service) mergeResponseKnowledge(ctx context.Context, out Response, known causal.Digest) error {
	if out.Knowledge.Genesis.Cluster == "" && out.KnowledgeVersion == (causal.Digest{}) {
		return nil
	}
	request := Request{KnowledgeVersion: out.KnowledgeVersion, KnowledgeBase: out.KnowledgeBase, KnowledgeDeltas: out.KnowledgeDeltas}
	if out.Knowledge.Genesis.Cluster != "" {
		request.Knowledge = &out.Knowledge
	}
	_, _, err := s.acceptKnowledge(ctx, request)
	return err
}

// knowledgeHint returns only an already-built bundle version. A stale/missing
// cache requests a background sync; a write never rebuilds it or takes build.
// FactsDigest is not a wire version: only hashes of verified bundles go on wire.
func (s *Service) knowledgeHint() (version causal.Digest, stale bool, err error) {
	if err = s.knowledge.bind(s.Store); err != nil {
		return version, true, err
	}
	stamp, cached := s.Store.CachedFactsDigest()
	w := &s.knowledge
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.frame == nil {
		return version, true, nil
	}
	return w.frame.version, !cached || w.stamp != stamp, nil
}

// syncKnowledgeAsync coalesces by host and bounds all workers for this service.
// Saturation drops a hint, never a write; subsequent writes and periodic gossip
// retry convergence. Failed exchanges back off while retaining their slot.
func (s *Service) syncKnowledgeAsync(host string) {
	if host == "" || host == s.Self.Host || s.Peers == nil {
		return
	}
	w := &s.knowledge
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	if st, ok := w.syncing[host]; ok {
		st.pending = true
		w.mu.Unlock()
		return
	}
	if len(w.syncing) >= knowledgeSyncLimit {
		w.mu.Unlock()
		metrics.Gossip.AsyncSyncDropped.Add(1)
		return
	}
	if w.syncing == nil {
		w.syncing = map[string]*knowledgeSync{}
	}
	if w.syncCtx == nil {
		w.syncCtx, w.syncStop = context.WithCancel(context.Background())
	}
	st := &knowledgeSync{}
	w.syncing[host] = st
	baseCtx := w.syncCtx
	w.syncWg.Add(1)
	w.mu.Unlock()

	metrics.Gossip.AsyncSyncs.Add(1)
	go func() {
		defer w.syncWg.Done()
		for round := 0; round < 2; round++ {
			if baseCtx.Err() != nil {
				break
			}
			callCtx, cancel := context.WithTimeout(baseCtx, knowledgeAsyncSyncTimeout)
			_, err := s.exchangeKnowledge(callCtx, host, Request{Kind: "exchange"})
			cancel()
			if err != nil {
				if baseCtx.Err() == nil {
					metrics.Gossip.AsyncSyncFailures.Add(1)
				}
				// Coalesce failure bursts, including when this was the last round.
				select {
				case <-baseCtx.Done():
				case <-time.After(time.Duration(round+1) * 100 * time.Millisecond):
				}
			}
			w.mu.Lock()
			again := (err != nil || st.pending) && !w.closed
			st.pending = false
			if !again {
				delete(w.syncing, host)
				w.mu.Unlock()
				return
			}
			w.mu.Unlock()
			// Only run a follow-up round if our version still differs from what
			// the peer has acknowledged after the first bidirectional exchange.
			if version, stale, e := s.knowledgeHint(); err == nil && e == nil && !stale && w.peerHas(host, version) {
				break
			}
		}
		w.mu.Lock()
		delete(w.syncing, host)
		w.mu.Unlock()
	}()
}

// exchangeWrite never constructs or merges global Knowledge. Even a legacy
// peer's metadata cannot delay returning a committed write or mask its result.
func (s *Service) exchangeWrite(ctx context.Context, host string, r Request) (Response, error) {
	version, stale, err := s.knowledgeHint()
	if err != nil {
		return Response{}, err
	}
	r.Knowledge = nil
	r.KnowledgeVersion = causal.Digest{}
	r.KnownKnowledge = version
	r.AsyncKnowledge = true
	out, callErr := s.Peers.Exchange(ctx, host, r)
	out.AppliedLocally = false
	if stale || out.KnowledgeStale || out.hasKnowledge() || !s.knowledge.peerHas(host, version) {
		s.syncKnowledgeAsync(host)
	}
	return out, callErr
}

// exchangePrepared is reserved for a lot whose causal dependencies were synced
// before fencing. The operation payload and durable permission checks remain
// mandatory. Missing dependencies fail the lot; they never install by gossip.
func (s *Service) exchangePrepared(ctx context.Context, host string, r Request) (Response, error) {
	r.AsyncKnowledge = true
	r.Knowledge = nil
	r.KnowledgeVersion = causal.Digest{}
	version, _, err := s.knowledgeHint()
	if err != nil {
		return Response{}, err
	}
	r.KnownKnowledge = version
	out, err := s.Peers.Exchange(ctx, host, r)
	out.AppliedLocally = false
	// The handoff exchanges facts after durable completion. Do not spawn a
	// competing global merge for each frozen-lot control response.
	return out, err
}

func (s *Service) exchangeKnowledge(ctx context.Context, host string, r Request) (Response, error) {
	if r.Kind == "write" {
		return s.exchangeWrite(ctx, host, r)
	}
	if summaryRPC(r.Kind) {
		return s.exchangeSummary(ctx, host, r)
	}
	if inventoryRPC(r.Kind) {
		r.AsyncKnowledge = true
		r.Knowledge = nil
		r.KnowledgeVersion, r.KnownKnowledge, r.KnowledgeBase = causal.Digest{}, causal.Digest{}, causal.Digest{}
		out, err := s.Peers.Exchange(ctx, host, r)
		out.AppliedLocally = false
		return out, err
	}
	return s.exchangeFullKnowledge(ctx, host, r)
}

// Inventories discover successors through the page's local durable directory.
// They neither carry nor repair a global authority bundle in their critical path.
func inventoryRPC(kind string) bool { return kind == KindInventoryPrefix || kind == "inventory" }

func summaryRPC(kind string) bool { return kind == KindSummaryContribute || kind == KindSummaryGet }

// Derived summaries need the same routing projection, not the entire history
// of data certificates. A mismatch refuses the result and repairs out of band.
// Inventories instead follow local successor referrals.
func (s *Service) exchangeSummary(ctx context.Context, host string, r Request) (Response, error) {
	if err := s.knowledge.bind(s.Store); err != nil {
		return Response{}, err
	}
	routing, err := s.Store.CausalRouting()
	if err != nil {
		return Response{}, err
	}
	r.RoutingDigest = routing.RoutingDigest()
	r.Knowledge = nil
	r.KnowledgeVersion = causal.Digest{}
	r.KnownKnowledge = causal.Digest{}
	r.AsyncKnowledge = true
	out, callErr := s.Peers.Exchange(ctx, host, r)
	out.AppliedLocally = false
	if out.RoutingDigest == (causal.Digest{}) && (callErr == nil || out.hasKnowledge()) {
		// An older peer does not implement routing stamps. Preserve its
		// validated bidirectional path; absolute summaries tolerate the retry.
		r.RoutingDigest = causal.Digest{}
		r.AsyncKnowledge = false
		return s.exchangeFullKnowledge(ctx, host, r)
	}
	latest, e := s.Store.CausalRouting()
	if e != nil {
		return out, e
	}
	if out.RoutingDigest != r.RoutingDigest || latest.RoutingDigest() != r.RoutingDigest {
		s.syncKnowledgeAsync(host)
		if callErr == nil {
			callErr = causal.ErrDependency
		}
	}
	return out, callErr
}

func (s *Service) exchangeFullKnowledge(ctx context.Context, host string, r Request) (Response, error) {
	frame, err := s.knowledgeFrame(ctx)
	if err != nil {
		return Response{}, err
	}
	done, _ := s.knowledge.carryFull(ctx, host, frame.version)
	defer done()
	head, enabled := s.knowledge.peers.deltaHead(host)
	if !enabled {
		head = causal.Digest{}
		// A first contact may already know this exact receipt via another peer.
		// Probe only a locally retained full-frame receipt, never an invented
		// delta base. NeedKnowledge still refuses before dispatch and retries full.
		if coverageContains(s.knowledge.deltas.get(frame.version), frame.coverage()) {
			head = frame.version
		}
	}
	r.KnowledgeDeltas = true
	for attempt := 0; attempt < 2; attempt++ {
		packet := s.knowledge.packet(frame, head)
		r.Knowledge, r.KnowledgeVersion, r.KnowledgeBase = packet.body, packet.version, packet.base
		r.KnownKnowledge = packet.version
		out, callErr := s.Peers.Exchange(ctx, host, r)
		out.AppliedLocally = false
		if out.NeedKnowledge && attempt == 0 {
			head = causal.Digest{} // refusal preceded dispatch; safe full retry
			continue
		}
		if err := s.mergeResponseKnowledge(ctx, out, r.KnownKnowledge); err != nil {
			return out, err
		}
		shared := out.KnowledgeVersion
		if shared == (causal.Digest{}) {
			shared = out.AcceptedKnowledge
		}
		if shared != (causal.Digest{}) {
			// Writes compare complete-frame hints in O(1), not packet receipt hashes.
			current, e := s.knowledgeFrame(ctx)
			if e != nil {
				return out, e
			}
			s.knowledge.deltas.restrict(shared, current.coverage())
			covered := causal.Digest{}
			if coverageContains(s.knowledge.deltas.get(shared), current.coverage()) {
				covered = current.version
			}
			s.knowledge.acknowledge(host, covered)
			s.knowledge.peers.deltaAck(host, shared, out.KnowledgeDeltas)
		}
		return out, callErr
	}
	return Response{}, causal.ErrDependency
}
