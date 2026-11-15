package indexus

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/metrics"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// summaryTopology keeps advisory membership and physical placement from one
// durable snapshot together. It never grants permission to write.
type summaryTopology struct {
	view  *tree.View
	local bool
}

func (m *meshRuntime) currentView() *tree.View {
	if cached := m.topology.Load(); cached != nil {
		return cached.view
	}
	return nil
}

type meshRuntime struct {
	readSlots         chan struct{}
	reads             readCache
	summaryEpoch      uint64
	compaction        atomic.Pointer[CausalCompactionConfig]
	compactionRunning atomic.Bool
	lastWrite         atomic.Int64
	lastColdAttempt   atomic.Int64
	gossipRound       atomic.Uint64
	writes            atomic.Int64 // client writes seen, for the COLD-2 cool meter
	cool              coolMeter
	lastColdResult    atomic.Pointer[causalCompactionResult]
	service           *mesh.Service
	topology          atomic.Pointer[summaryTopology]
	summaryMu         sync.Mutex
	refreshMu         ctxMutex
	inventoryMu       ctxMutex
	pushMu            sync.Mutex
	// pushing / pushAgain coalesce concurrent meshSendEdge triggers into one
	// in-flight pass plus one follow-up, so a slow flush does not serialize a
	// stack of identical full-edge scans behind pushMu.
	pushing         bool
	pushAgain       bool
	summaries       *summaryFold
	incoming        map[Key]summaryContribution
	summaryRevision uint64
	edges           map[Key]*summaryEdge
	// pendingEdges are the keys of edges holding a value to send; a flush
	// walks them, not every boundary. One timer serves them all.
	pendingEdges     map[Key]struct{}
	flushTimer       *time.Timer
	exportKeys       *exportKeys
	flushAt          time.Time
	lastDigest       causal.Digest
	lastReconcile    time.Time
	lastFoldDigest   causal.Digest
	lastFold         time.Time
	lastFoldRevision uint64
	// Only the most recently started fold may publish its completion.
	foldAttempt uint64
	// fullTicks keeps the boundary reconciliation running for a few ticks
	// after an authority change: peers merge the change at their own pace and
	// the first poll after it often sees their pre-change views.
	fullTicks int
	// pollEvery is the current boundary poll cadence; quietSince holds the
	// counters seen by the last poll (see meshSummaryActiveLocked).
	pollEvery  time.Duration
	quietSince struct{ write, accepted, pushFailures int64 }
	// pollRound rotates the steady-state boundary poll over remote hosts.
	pollRound atomic.Uint64
	stats     summaryStats
}

// summaryStats counts the derived-summary protocol's outcomes so an operator
// or a benchmark can tell a stalled repair from a slow one.
type summaryStats struct {
	accepted, droppedNotOwner, droppedStaleHolder atomic.Int64
	pushBatches, pushFailures                     atomic.Int64
	pollCalls, pollFailures                       atomic.Int64
	// pollChanged counts contributions a poll brought in that changed a
	// parent: repairs the push path did not deliver.
	pollChanged atomic.Int64
	// flushes counts meshSendEdge passes; flushMaxMS is the slowest pass and
	// flushLastMS the latest, so a stalled push path shows as a large pass
	// rather than a mysteriously late root.
	flushes, flushMaxMS, flushLastMS atomic.Int64
}

// SummaryStats is a snapshot of the derived-summary protocol counters:
// contributions accepted, dropped because this vnode does not own the parent,
// dropped because the sender is no longer the child's owner, push batches sent
// and failed, reconciliation polls sent and failed.
type SummaryStats struct {
	Accepted, DroppedNotOwner, DroppedStaleHolder int64
	PushBatches, PushFailures                     int64
	PollCalls, PollFailures, PollChanged          int64
	Flushes, FlushMaxMS, FlushLastMS              int64
	// PendingEdges is the number of boundary edges holding a value not yet
	// acknowledged by their parent's owner.
	PendingEdges int
}

func (n *Node) SummaryStats() SummaryStats {
	if n.mesh == nil {
		return SummaryStats{}
	}
	s := &n.mesh.stats
	out := SummaryStats{
		Accepted: s.accepted.Load(), DroppedNotOwner: s.droppedNotOwner.Load(), DroppedStaleHolder: s.droppedStaleHolder.Load(),
		PushBatches: s.pushBatches.Load(), PushFailures: s.pushFailures.Load(),
		PollCalls: s.pollCalls.Load(), PollFailures: s.pollFailures.Load(), PollChanged: s.pollChanged.Load(),
		Flushes: s.flushes.Load(), FlushMaxMS: s.flushMaxMS.Load(), FlushLastMS: s.flushLastMS.Load(),
	}
	n.mesh.summaryMu.Lock()
	for _, edge := range n.mesh.edges {
		if edge != nil && edge.pending != nil {
			out.PendingEdges++
		}
	}
	n.mesh.summaryMu.Unlock()
	return out
}

func (n *Node) EnableCausalCluster(service *mesh.Service) error {
	if service == nil || service.Store == nil || service.Peers == nil || service.VNode.Name != n.Name() || n.mesh != nil {
		return fmt.Errorf("invalid causal runtime configuration")
	}

	runtime := &meshRuntime{
		readSlots: make(chan struct{}, batchParallelism),
		service:   service,
		edges:     map[Key]*summaryEdge{},
	}
	snapshot, err := service.Store.CausalRouting()
	if err != nil {
		return err
	}
	runtime.summaryEpoch, err = service.Store.NextSummaryEpoch()
	if err != nil {
		return err
	}
	n.mesh = runtime
	// Join publishes the activation before it finishes acquiring the cell; the
	// writes applied meanwhile must see this vnode as owner in the view, or
	// their summary propagation is routed by a view that predates the join.
	// The regions installed before that publication were not writable yet
	// (no active membership), so the install-time fold saw an empty
	// inventory: fold again now that they are.
	service.Activated = func() {
		_ = n.meshRefreshView()
		if foldTrace {
			fmt.Fprintf(os.Stderr, "fold-trigger node=%s activation\n", n.Name())
		}
		_, _ = n.meshFoldOnAuthorityChange(true)
	}
	return n.meshApplyView(snapshot, true)
}
func (n *Node) MeshData(ctx context.Context, request mesh.Request) (mesh.Response, error) {
	if n.mesh == nil {
		return mesh.Response{}, storage.ErrNotReady
	}
	if request.Kind == "write" {
		n.mesh.lastWrite.Store(time.Now().UnixNano())
		n.mesh.writes.Add(1)
	}
	var response mesh.Response
	var err error
	// Writes go straight to Handle: it applies when this disk holds durable
	// writable authority and otherwise forwards along the authority chain.
	// Pre-routing by the XOR view here would, during a handoff, send a write to
	// the new owner before its grant is installed; that node forwards it back
	// along authority, the view forwards it again, and the write bounces for up
	// to 64 hops while the region moves. appliedHere marks the one invocation
	// that applied the record; a relayed response that names this vnode as the
	// applier must not fold the delta again.
	response, err = n.mesh.service.Handle(ctx, request)
	appliedHere := err == nil && request.Record != nil && response.AppliedLocally
	// Handle merged the request's piggybacked topology. Refresh the cached
	// view before judging a contribution, or a child pushing right after a
	// handoff is rejected as a stale holder by a view that predates it.
	//
	// Writes (and install/activation) may also re-push every owned boundary
	// whose parent owner moved. Contribute/Get must NOT: under a handoff
	// storm every piggybacked digest change would re-queue the whole edge
	// set, pushAgain would stack full flushes, and flush_max climbs into
	// tens of seconds while write ACK collapses. Ownership checks only need
	// the swapped view; polls and the next write-side refresh cover the
	// edges a Contribute would have re-armed.
	var refreshErr error
	switch request.Kind {
	case "write":
		refreshErr = n.meshRefreshViewIfChanged()
	case mesh.KindSummaryContribute, mesh.KindSummaryGet:
		refreshErr = n.meshSyncViewIfChanged()
	default:
		refreshErr = n.meshRefreshView()
	}
	if err == nil {
		err = refreshErr
	}
	if err == nil && request.Kind == mesh.KindSummaryContribute && len(request.Contributions) > 0 {
		err = n.meshAcceptContributionBatch(request.Contributions)
	}
	if err == nil && request.Kind == mesh.KindSummaryGet {
		response.Contributions, response.SummaryMore = n.meshExportWirePage(request.Zone.Collection, request.Locations, request.TargetVNode.Name, request.SummaryPage)
	}
	if err == nil && (request.Kind == "install" || request.Kind == mesh.KindColdWitness) {
		// The certified bytes are now local and writable: fold them like any
		// other durable commit instead of waiting for the maintenance tick. The
		// install itself is durable; a fold refused by a still-frozen sibling
		// transfer is simply retried by the next Update.
		if foldTrace {
			fmt.Fprintf(os.Stderr, "fold-trigger node=%s install\n", n.Name())
		}
		if _, foldErr := n.meshFoldOnAuthorityChange(true); foldErr != nil && foldTrace {
			fmt.Fprintf(os.Stderr, "fold-error node=%s install: %v\n", n.Name(), foldErr)
		}
	}
	if response.Applied && request.Record != nil {
		key := Key{Collection: request.Record.Collection, Location: request.Record.Location}
		n.heatMu.Lock()
		if n.zoneHeat == nil {
			n.zoneHeat = map[Key]int64{}
		}
		n.zoneHeat[key]++
		n.heatMu.Unlock()
		if n.autoscale != nil {
			n.autoscale.RecordInsertAt(key.Collection, key.Location)
		}
		if appliedHere {
			n.meshOnLocalWrite(*request.Record, response.Previous, response.Mutation.Seq)
		}
	}
	return response, err
}

// meshRefreshViewIfChanged refreshes membership or local physical placement
// from one durable snapshot. Unchanged topology needs no view reconstruction.
func (n *Node) meshRefreshViewIfChanged() error {
	return n.meshApplyViewIfChanged(true)
}

// meshSyncViewIfChanged updates membership and placement without re-arming
// every remote-parent edge. Summary RPC
// handlers use this so piggybacked topology does not amplify flush work.
func (n *Node) meshSyncViewIfChanged() error {
	return n.meshApplyViewIfChanged(false)
}

func (n *Node) meshApplyViewIfChanged(repushBoundaries bool) error {
	snapshot, err := n.mesh.service.Store.CausalRouting()
	if err != nil {
		return err
	}
	holder, _, placementErr := snapshot.Placement(n.Name())
	local := placementErr == nil && holder.Storage == n.mesh.service.Self.Storage
	if cached := n.mesh.topology.Load(); cached != nil && causal.Digest(cached.view.Digest) == snapshot.Digest() && cached.local == local {
		return nil
	}
	return n.meshApplyView(snapshot, repushBoundaries)
}

func (n *Node) meshRefreshView() error {
	snapshot, err := n.mesh.service.Store.CausalRouting()
	if err != nil {
		return err
	}
	return n.meshApplyView(snapshot, true)
}

func (n *Node) meshApplyView(snapshot storage.RoutingSnapshot, repushBoundaries bool) error {
	current := snapshot.Current()
	holder, _, placementErr := snapshot.Placement(n.Name())
	cached := n.mesh.topology.Swap(&summaryTopology{
		view: current, local: placementErr == nil && holder.Storage == n.mesh.service.Self.Storage,
	})
	var previous *tree.View
	if cached != nil {
		previous = cached.view
	}
	if repushBoundaries && (previous == nil || previous.Digest != current.Digest) {
		// A topology change moves parents between vnodes. The children hold
		// the truth and did not change, so nothing would ever push them to the
		// new parent owner; re-push every owned zone whose parent owner moved.
		// Polls remain the safety net for what this misses.
		n.meshRepushBoundaries(previous, current)
	}
	grants, err := snapshot.Grants(tree.Region{})
	if err != nil {
		return err
	}
	for _, grant := range grants {
		if grant.Holder.VNode == n.Name() || !current.HasName(grant.Holder.VNode) {
			continue
		}
		contact, err := n.contactForPlacement(grant.Holder.VNode, grant.Holder.Host)
		if err != nil {
			return err
		}
		n.register([]Contact{contact})
	}
	return nil
}
func (n *Node) JoinCausalCluster(ctx context.Context) error {
	if n.mesh == nil {
		return storage.ErrNotReady
	}
	if err := n.mesh.service.Join(ctx); err != nil {
		return err
	}
	return n.meshRefreshView()
}
func (n *Node) meshMaintainContext(parent context.Context) error {
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	// Bounded anti-entropy: one partner per XOR bucket, rotating (GOS-1).
	peers, err := n.mesh.service.GossipTargets(n.mesh.gossipRound.Add(1))
	if err != nil {
		return err
	}
	roundStarted := time.Now()
	defer func() {
		metrics.Gossip.Rounds.Add(1)
		metrics.Gossip.Partners.Store(int64(len(peers)))
		metrics.Gossip.RoundNanos.Store(int64(time.Since(roundStarted)))
	}()
	syncErr := n.mesh.service.Sync(ctx, peers)
	err = errors.Join(syncErr, n.mesh.service.Resume(ctx), n.mesh.service.Rebalance(ctx), n.meshRefreshView())
	// Resume and Rebalance may have installed or released regions locally.
	if _, foldErr := n.meshFoldOnAuthorityChangeContext(parent, false); foldErr != nil {
		err = errors.Join(err, foldErr)
	}
	if errors.Is(err, causal.ErrConflict) {
		return errors.Join(storage.ErrConflict, err)
	}
	return err
}
func (n *Node) meshWrite(item *Item, root string, deleted bool) error {
	if err := checkKey(item, root); err != nil {
		return err
	}
	if n.full.Load() || n.autoscale.ClientWritesBlocked() {
		return ErrNodeFull
	}
	request := item.RequestID
	if request == "" {
		var id [16]byte
		if _, err := rand.Read(id[:]); err != nil {
			return err
		}
		request = hex.EncodeToString(id[:])
	}
	record := storage.Record{Collection: item.Collection, Location: item.Location, ID: item.Id, Metrics: append([]float64(nil), item.Metrics...), Deleted: deleted, Payload: append([]byte(nil), item.Payload...)}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	version, err := n.mesh.service.KnowledgeVersion()
	if err != nil {
		return err
	}
	metrics.Writes.Received.Add(1)
	started := time.Now()
	_, err = n.MeshData(ctx, mesh.Request{Kind: "write", RequestID: request, Record: &record, KnownKnowledge: version})
	if err != nil {
		metrics.Writes.Refused.Add(1)
		return err
	}
	metrics.Writes.Acknowledged.Add(1)
	metrics.Writes.Latency.Observe(time.Since(started))
	return nil
}
func (n *Node) meshGet(ctx context.Context, collection, location string, deep, refresh bool) (Contact, *Set, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	zone, err := NewZoneKey(collection, location)
	if err != nil {
		return nil, nil, err
	}
	// A map drill asks for one prefix at a time. The derived summary already
	// holds that prefix's direct children, so answer from memory. Falling
	// through scans every durable record on the holder — once per location.
	contact, local, err := n.meshReadRoute(zone)
	if err != nil {
		return nil, nil, err
	}
	if !deep && !local {
		return contact, nil, nil
	}
	// Only a local derived read needs to publish pending ancestry first.
	// Strict/remote reads use durable QueryPrefix below: draining unrelated
	// ingress writes adds work without improving that authoritative result.
	if local && !refresh {
		if set, ok := n.meshSetFromSummary(zone.Collection, zone.Location); ok {
			return contact, set, nil
		}
		if n.meshEnsureSummaryContext(ctx) {
			if set, ok := n.meshSetFromSummary(zone.Collection, zone.Location); ok {
				return contact, set, nil
			}
		}
	}

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	inventory, err := n.mesh.service.QueryPrefixMetrics(ctx, collection, location)
	if err != nil {
		return nil, nil, err
	}
	// Query may have learned a newer placement. Return a current route hint
	// through the same resolver used for shallow and cached reads.
	contact, _, err = n.meshReadRoute(zone)
	if err != nil {
		return nil, nil, err
	}
	groups := newZoneGroups(location)
	for _, snap := range inventory {
		if snap.Zone.Collection != collection || !strings.HasPrefix(snap.Zone.Location, groups.path) {
			continue
		}
		for _, record := range snap.Records {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			if record.Deleted || record.Location != snap.Zone.Location {
				continue
			}
			groups.add(record.Location, record.Weight, record.Metrics)
		}
	}
	return contact, groups.set(), nil
}
func (n *Node) durableStore() *storage.Store {
	if n.mesh != nil {
		return n.mesh.service.Store
	}

	return nil
}
func (n *Node) reserveScalePlan(plan TopologyPlan) error { return n.mesh.service.Reserve(plan) }
func (n *Node) contactForPlacement(vnodeName, endpointText string) (Contact, error) {
	if vnodeName == n.Name() && (n.mesh == nil || endpointText == n.mesh.service.Self.Host) {
		return n, nil
	}
	endpoint, err := url.Parse(endpointText)
	if err != nil {
		return nil, err
	}
	host, portText, err := net.SplitHostPort(endpoint.Host)
	if err != nil {
		return nil, err
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		return nil, err
	}
	return n.newContact(vnodeName, map[string]any{host: nil}, port), nil
}
