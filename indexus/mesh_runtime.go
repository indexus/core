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
	"sync/atomic"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/metrics"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/summary"
	"github.com/indexus/go-indexus-core/internal/tree"
)

type meshRuntime struct {
	readSlots         chan struct{}
	reads             readCache
	compaction        atomic.Pointer[CausalCompactionConfig]
	replicate         atomic.Bool // convergent replication sync (EnableReplication)
	compactionRunning atomic.Bool
	lastWrite         atomic.Int64
	demandAt          time.Time // last autoscale tick: write demand rate
	demandSeen        int64
	lastColdAttempt   atomic.Int64
	gossipRound       atomic.Uint64
	writes            atomic.Int64 // client writes seen, for the COLD-2 cool meter
	cool              coolMeter
	lastColdResult    atomic.Pointer[causalCompactionResult]
	service           *mesh.Service
	summary           *summary.Tree
}

var foldTrace = os.Getenv("INDEXUS_FOLD_TRACE") == "1"

// SummaryMetrics is the summary push for GET /metrics: flush passes, the
// slowest and the latest pass, and the edges still waiting for their parent.
func (n *Node) SummaryMetrics() map[string]any {
	s := n.SummaryStats()
	return map[string]any{"flushes": s.Flushes, "flush_max_ms": s.FlushMaxMS, "flush_last_ms": s.FlushLastMS, "pending_edges": s.PendingEdges, "push_batches": s.PushBatches, "push_failures": s.PushFailures,
		"value_ms": s.ValueMS, "push_ms": s.PushMS, "valued": s.Valued, "unchanged": s.Unchanged}
}

// SummaryStats is a snapshot of the derived-summary protocol counters.
type SummaryStats = summary.Stats

func (n *Node) SummaryStats() SummaryStats {
	if n.mesh == nil {
		return SummaryStats{}
	}
	return n.mesh.summary.Stats()
}

func (n *Node) EnableCausalCluster(service *mesh.Service) error {
	if service == nil || service.Store == nil || service.Peers == nil || service.VNode.Name != n.Name() || n.mesh != nil {
		return fmt.Errorf("invalid causal runtime configuration")
	}

	snapshot, err := service.Store.CausalRouting()
	if err != nil {
		return err
	}
	epoch, err := service.Store.NextSummaryEpoch()
	if err != nil {
		return err
	}
	runtime := &meshRuntime{readSlots: make(chan struct{}, batchParallelism), service: service}
	runtime.summary = summary.New(service, epoch, summary.Hooks{
		LastWrite:   runtime.lastWrite.Load,
		Quiet:       n.inventoryQuiet,
		RefreshView: n.meshRefreshViewIfChanged,
		Reconciled:  n.meshScheduleCompaction,
	})
	n.mesh = runtime
	// A donor refuses a new joiner once its autoscale has cooled down.
	service.Wanted = func() bool { return n.autoscale == nil || n.autoscale.Wanted() }
	service.Heat = n.zoneWriteHeat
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
		_, _ = n.mesh.summary.Fold(context.Background(), true)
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
		err = n.mesh.summary.AcceptBatch(request.Contributions)
	}
	if err == nil && request.Kind == mesh.KindSummaryGet {
		response.Contributions, response.SummaryMore = n.mesh.summary.ExportPage(request.Zone.Collection, request.Locations, request.TargetVNode.Name, request.SummaryPage)
	}
	if err == nil && (request.Kind == "install" || request.Kind == mesh.KindColdWitness) {
		// The certified bytes are now local and writable: fold them like any
		// other durable commit instead of waiting for the maintenance tick. The
		// install itself is durable; a fold refused by a still-frozen sibling
		// transfer is simply retried by the next Update.
		if foldTrace {
			fmt.Fprintf(os.Stderr, "fold-trigger node=%s install\n", n.Name())
		}
		if _, foldErr := n.mesh.summary.Fold(context.Background(), true); foldErr != nil && foldTrace {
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
			n.mesh.summary.OnLocalWrite(*request.Record, response.Previous)
		}
	}
	if request.AsyncKnowledge && (request.Kind == mesh.KindSummaryContribute || request.Kind == mesh.KindSummaryGet) {
		routing, e := n.mesh.service.Store.CausalRouting()
		if e != nil {
			return response, e
		}
		response.RoutingDigest = routing.RoutingDigest()
		if request.RoutingDigest != (causal.Digest{}) && request.RoutingDigest != response.RoutingDigest {
			response.Contributions = nil
			if err == nil {
				err = causal.ErrDependency
			}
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
	if n.mesh.summary.ViewIs(snapshot.Digest(), local) {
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
	n.mesh.summary.SetView(current, placementErr == nil && holder.Storage == n.mesh.service.Self.Storage, repushBoundaries)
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

// Each maintenance phase has its own deadline. With one 30 s budget for the
// whole round, a slow gossip partner spent it in Sync, and Resume and
// Rebalance then ran with an expired context every round: a frozen handoff
// never moved while any partner was slow (REM-88).
const (
	maintainSyncBudget  = 10 * time.Second
	maintainPhaseBudget = 30 * time.Second
)

// maintainPhases runs sync, then every phase, each under its own deadline
// derived from parent, and joins their errors: one failing phase does not
// skip the next.
func maintainPhases(parent context.Context, sync func(context.Context) error, phases ...func(context.Context) error) error {
	return maintainPhasesWithin(parent, maintainSyncBudget, maintainPhaseBudget, sync, phases...)
}

// maintainPhasesWithin is maintainPhases with the given budgets.
func maintainPhasesWithin(parent context.Context, syncBudget, phaseBudget time.Duration, sync func(context.Context) error, phases ...func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(parent, syncBudget)
	err := sync(ctx)
	cancel()
	for _, phase := range phases {
		ctx, cancel := context.WithTimeout(parent, phaseBudget)
		err = errors.Join(err, phase(ctx))
		cancel()
	}
	return err
}

func (n *Node) meshMaintainContext(parent context.Context) error {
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
	service := n.mesh.service
	phases := []func(context.Context) error{service.Resume, service.Rebalance}
	if n.mesh.replicate.Load() {
		phases = append(phases, service.SendHeartbeats, service.Replicate, service.RepairAllFallback)
	}
	err = maintainPhases(parent, func(ctx context.Context) error { return service.Sync(ctx, peers) }, phases...)
	err = errors.Join(err, n.meshRefreshView())
	// Resume and Rebalance may have installed or released regions locally.
	if _, foldErr := n.mesh.summary.Fold(parent, false); foldErr != nil {
		err = errors.Join(err, foldErr)
	}
	if errors.Is(err, causal.ErrConflict) {
		return errors.Join(storage.ErrConflict, err)
	}
	return err
}
func (n *Node) meshWrite(item *Item, root string, deleted bool) (WriteRoute, error) {
	if err := checkKey(item, root); err != nil {
		return WriteRoute{}, err
	}
	if n.full.Load() || n.autoscale.ClientWritesBlocked() {
		return WriteRoute{}, ErrNodeFull
	}
	request := item.RequestID
	if request == "" {
		var id [16]byte
		if _, err := rand.Read(id[:]); err != nil {
			return WriteRoute{}, err
		}
		request = hex.EncodeToString(id[:])
	}
	record := storage.Record{Collection: item.Collection, Location: item.Location, ID: item.Id, Metrics: append([]float64(nil), item.Metrics...), Deleted: deleted, Payload: append([]byte(nil), item.Payload...)}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// A local API write needs no global Knowledge version. In particular, do
	// not rebuild a bundle here before the mesh's compact write path starts.
	metrics.Writes.Received.Add(1)
	started := time.Now()
	response, err := n.MeshData(ctx, mesh.Request{Kind: "write", RequestID: request, Record: &record, AsyncKnowledge: true})
	if err != nil {
		metrics.Writes.Refused.Add(1)
		return WriteRoute{}, err
	}
	metrics.Writes.Acknowledged.Add(1)
	metrics.Writes.Latency.Observe(time.Since(started))
	return n.routeOf(response.AppliedBy), nil
}

// routeOf is the route of a write applied by owner: its address and its
// cell in this node's view, or nothing when this node applied it. The
// cell is computed here, from the view in memory, only for a relayed write;
// the owner adds nothing to its answer.
func (n *Node) routeOf(owner causal.Holder) WriteRoute {
	if owner.Host == "" || owner == n.mesh.service.Self {
		return WriteRoute{}
	}
	view := n.topologyView()
	if view == nil {
		return WriteRoute{Owner: owner.Host}
	}
	cell, err := tree.Cell(view, owner.VNode)
	if err != nil {
		return WriteRoute{Owner: owner.Host}
	}
	return WriteRoute{Owner: owner.Host, Cell: EncodeCell(cell)}
}

// EncodeCell writes a region as its mask and its value in hexadecimal,
// "mask/value": a key's zone ID is in the region when ID & mask == value.
func EncodeCell(r tree.Region) string {
	return hex.EncodeToString(r.Mask[:]) + "/" + hex.EncodeToString(r.Value[:])
}

// DecodeCell reads EncodeCell.
func DecodeCell(s string) (tree.Region, error) {
	var r tree.Region
	mask, value, ok := strings.Cut(s, "/")
	m, e1 := hex.DecodeString(mask)
	v, e2 := hex.DecodeString(value)
	if !ok || e1 != nil || e2 != nil || len(m) != len(r.Mask) || len(v) != len(r.Value) {
		return r, fmt.Errorf("cell %q: want mask/value, %d bytes each in hexadecimal", s, len(r.Mask))
	}
	copy(r.Mask[:], m)
	copy(r.Value[:], v)
	if !r.Valid() {
		return r, fmt.Errorf("cell %q: value outside its mask", s)
	}
	return r, nil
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
		if set, ok := n.mesh.summary.Set(zone.Collection, zone.Location); ok {
			return contact, set, nil
		}
		if n.mesh.summary.Ensure(ctx) {
			if set, ok := n.mesh.summary.Set(zone.Collection, zone.Location); ok {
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
	described, err := n.mesh.service.Store.CollectionOf(collection)
	if err != nil {
		return nil, nil, err
	}
	groups := summary.NewGroupsOf(collection, location, described)
	for _, snap := range inventory {
		if snap.Zone.Collection != collection || !strings.HasPrefix(snap.Zone.Location, groups.Path) {
			continue
		}
		for _, record := range snap.Records {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			if record.Deleted || record.Location != snap.Zone.Location {
				continue
			}
			groups.AddRecord(record.Location, record.ID, record.Weight, record.Metrics)
		}
	}
	return contact, groups.Set(), nil
}

// meshReadRoute is the holder that answers a read of zone, and whether it is
// this node.
func (n *Node) meshReadRoute(zone tree.ZoneKey) (Contact, bool, error) {
	snapshot, err := n.mesh.service.Store.CausalRouting()
	if err != nil {
		return nil, false, err
	}
	holder, err := snapshot.Route(zone.ID)
	if err != nil {
		return nil, false, err
	}
	contact, err := n.contactForPlacement(holder.VNode, holder.Host)
	local := holder.VNode == n.Name() && holder.Storage == n.mesh.service.Self.Storage
	return contact, local, err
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
