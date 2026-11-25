// Package mesh runs local handoffs and anti-entropy without a metadata quorum.
package mesh

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/metrics"
	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

type Knowledge struct {
	Root    tree.VNodeDescriptor
	Genesis causal.Genesis
	Delta   causal.TopologyDelta
}
type Request struct {
	// KnowledgeDeltas negotiates base-bound incremental metadata packets.
	KnowledgeDeltas bool          `json:",omitempty"`
	KnowledgeBase   causal.Digest `json:",omitzero"`
	// RoutingDigest fences derived summary exchanges by membership/placement.
	// It is distinct from a full Knowledge receipt and never authorizes writes.
	RoutingDigest causal.Digest `json:",omitzero"`
	// Subdivide permits a join donor to complete a smaller geometric region.
	// A successful reply does not claim coverage of the original request;
	// Join reads the certified residual leaves before asking for more.
	// Physical moves and cold retirement require their entire planned piece.
	Subdivide bool `json:",omitempty"`
	// AsyncKnowledge asks for a compact write/prepared-lot reply. It suppresses
	// metadata only; it never bypasses validation, installation or authority.
	AsyncKnowledge   bool                          `json:",omitempty"`
	Page             *storage.InventoryPageRequest `json:",omitzero"`
	KnowledgeVersion causal.Digest                 `json:",omitzero"`
	KnownKnowledge   causal.Digest                 `json:",omitzero"`
	Cold             *ColdProposal                 `json:",omitzero"`
	Retirement       *causal.RetirementRecord      `json:",omitzero"`
	Zone             tree.ZoneKey                  `json:",omitzero"`
	Mutations        []storage.Mutation            `json:",omitzero"`
	TargetVNode      tree.VNodeDescriptor          `json:",omitzero"`
	// Spawned: the joiner was started for an autoscale target; its donor may
	// answer ErrNotNeeded. A node added by an operator is never refused.
	Spawned      bool                    `json:",omitempty"`
	Kind         string                  `json:",omitzero"`
	Knowledge    *Knowledge              `json:",omitempty"`
	Token        causal.Token            `json:",omitzero"`
	Region       tree.Region             `json:",omitzero"`
	Target       causal.Holder           `json:",omitzero"`
	Operation    string                  `json:",omitzero"`
	Transfer     *storage.CausalTransfer `json:",omitzero"`
	Certificate  *causal.Certificate     `json:",omitzero"`
	ZoneTransfer *causal.ZoneTransfer    `json:",omitzero"`
	// ZoneTransfers are the flips of one unit (FLIP-UNIT).
	ZoneTransfers []causal.ZoneTransfer `json:",omitzero"`
	Seals         []storage.ZoneSeal    `json:",omitzero"`
	RequestID     string                `json:",omitzero"`
	Record        *storage.Record       `json:",omitzero"`
	Hops          int                   `json:",omitzero"`
	Locations     []string              `json:",omitzero"`
	// Contributions batches versioned absolute summaries for one destination.
	Contributions []Contribution `json:",omitzero"`
	// SummaryPage asks a boundary poll for one page: keys after a cursor, at
	// most Limit of them. A peer that ignores it answers the whole export.
	SummaryPage *SummaryPage `json:",omitzero"`
	// Batch carries several zones' mirror backlogs in one request; Zone and
	// Mutations remain for single-zone mirrors.
	Batch []storage.ZoneMutations `json:",omitzero"`
	// Warm asks a handoff to stop after the warm copy, leaving the source
	// writable; a later request without Warm freezes and completes it.
	Warm bool `json:",omitzero"`
	// Owner and Zones address shadow copies (replicate.go): the disk whose
	// zones they copy, and the zones asked about.
	Owner           causal.Holder           `json:",omitzero"`
	Zones           []tree.ZoneKey          `json:",omitzero"`
	FallbackEntries []storage.FallbackEntry `json:",omitzero"`
	RecordID        string                  `json:",omitzero"`
	// Collection and Description carry a collection description
	// (collections.go): its name and IXC1 bytes.
	Collection  string `json:",omitzero"`
	Description []byte `json:",omitzero"`
	// Descriptions are several, each named by its own hash (DESC-3).
	Descriptions [][]byte `json:",omitzero"`
	// Host is the addressee of a queued request; it is not sent.
	Host string `json:"-"`
}

// mirrorBatchZones bounds one mirror request. Diffuse regions hold one record
// per zone; without batching a handoff round paid one network call and one
// receiver transaction per changed zone.
const mirrorBatchZones = 512

// A warm copy freezes when its backlog is at most freezeBacklogFloor
// mutations, or when it stopped growing and stays under half the region's
// zones (freezeBacklogDivisor).
const (
	freezeBacklogFloor   = 256
	freezeBacklogDivisor = 2
)

const (
	KindSummaryContribute = "summary-contribute"
	KindSummaryGet        = "summary-get"
	// MaxWriteHops bounds forwarding of one write across holders whose
	// placements disagree; Handle applies the same bound on its authority chain.
	MaxWriteHops = 64
)

// Contribution is a versioned absolute child summary. Parents replace by
// holder then (epoch, generation, revision); they never add a bare delta. A summary-get
// with TargetVNode set returns the zones whose parent that vnode owns.
type Contribution struct {
	Epoch      uint64
	Holder     causal.Holder
	Collection string
	Location   string
	Metrics    []float64
	Revision   uint64
	Generation uint64
	Count      int
	// Exact is the one location of every record below Location, or empty
	// when there are several (or from a peer that does not send it). The
	// parent names that child by it (docs/protocol/query.md).
	Exact string `json:",omitempty"`
	// Digest is the hex SHA-256 of the collection's description, when it has
	// one (DESC-4): the parent folds the value only with that description.
	Digest string `json:",omitempty"`
}

// SummaryPage is the cursor of a paged boundary poll. Keys sort by collection
// then location; the page holds the keys strictly after (Collection, Location).
type SummaryPage struct {
	Collection, Location string
	Limit                int
}

type Response struct {
	KnowledgeDeltas bool          `json:",omitempty"`
	KnowledgeBase   causal.Digest `json:",omitzero"`
	RoutingDigest   causal.Digest `json:",omitzero"`
	// AsyncKnowledge marks a compact server reply, including a refusal. It is
	// transport metadata, never an authority or topology proof.
	AsyncKnowledge    bool                   `json:",omitempty"`
	Page              *storage.InventoryPage `json:",omitzero"`
	KnowledgeVersion  causal.Digest          `json:",omitzero"`
	AcceptedKnowledge causal.Digest          `json:",omitzero"`
	NeedKnowledge     bool                   `json:",omitempty"`
	// KnowledgeStale flags on a relayed write reply that the receiver's
	// knowledge version differs from the caller's KnownKnowledge, so the
	// caller can sync asynchronously via a dedicated exchange RPC instead of
	// carrying the full bundle on every write reply.
	KnowledgeStale bool                   `json:",omitempty"`
	ColdPin        *storage.ColdPin       `json:",omitzero"`
	ColdDirty      bool                   `json:",omitzero"`
	Progress       map[string]uint64      `json:",omitzero"`
	Knowledge      Knowledge              `json:",omitzero"`
	Mutation       storage.Mutation       `json:",omitzero"`
	AppliedBy      causal.Holder          `json:",omitzero"`
	Applied        bool                   `json:",omitzero"`
	AppliedCount   int                    `json:",omitzero"`
	FallbackEntry  *storage.FallbackEntry `json:",omitzero"`
	Record         *storage.Record        `json:",omitzero"`
	Degraded       bool                   `json:",omitzero"`
	Inventory      []storage.Snapshot     `json:",omitzero"`
	// Referrals are required sources, open point receivers and durable successors.
	// A reader follows them recursively (InventoryPage.Referrals).
	Referrals     []causal.Holder `json:",omitzero"`
	Contributions []Contribution  `json:",omitzero"`
	// SummaryMore says a paged boundary poll has keys after this page.
	SummaryMore bool `json:",omitzero"`
	// Previous is the record replaced by an applied write, so the applying
	// holder can update derived summaries by exact delta.
	Previous *storage.Record `json:",omitzero"`
	// AppliedLocally is set by the Handle invocation that committed the write
	// on this disk. It never crosses the wire and is cleared on every relay, so
	// a response that bounced through the applier is not mistaken for its own.
	AppliedLocally bool `json:"-"`
	// Durability is DurabilityReplicated or DurabilityLocal when the applier
	// replicates writes (ReplicateWrites); empty otherwise.
	Durability string `json:",omitzero"`
	// Description is the IXC1 bytes a get-collection asked for.
	Description []byte `json:",omitzero"`
}
type Transport interface {
	Exchange(context.Context, string, Request) (Response, error)
}
type Service struct {
	knowledge knowledgeWire
	Store     *storage.Store
	Self      causal.Holder
	VNode     tree.VNodeDescriptor
	Peers     Transport
	// Activated, when set, runs right after this vnode publishes its own
	// activation. A join keeps acquiring regions after that point, so a node
	// caching a routing view refreshes it here rather than when Join returns.
	Activated func()
	// Prevent overlapping retries of this receiver's join, without serializing
	// other machines or independent donor authority tokens.
	join sync.Mutex
	// Join and concurrent install-zone handlers can both publish this disk's
	// first activation. Reserve its causal dot and proof as one local action.
	activationMu sync.Mutex
	// One successor per token; independent certified regions share only the
	// store's short transactional writer lock, not a network-length mutex.
	handoffTokens tokenGates
	coldMu        sync.Mutex
	// jobs runs each donor handoff once, in the background (HANDOFF-STREAM).
	jobs handoffJobs
	// WriteRate, when positive, caps the writes this vnode applies per second
	// (CAP-2, experiments only).
	WriteRate float64
	writeCap  writeCap
	// routes are the entry hints of WRITE-HINT-1, under routeMu (a leaf:
	// never held across a call).
	routeMu sync.Mutex
	routes  zoneRoutes
	// Demand counts the writes this vnode applied or refused at its cap: its
	// write load, the scale-up signal that does not depend on the host.
	Demand atomic.Int64
	// Wanted, when set, reports that this vnode still wants a peer (its
	// autoscale was under pressure recently). A new joiner started for an
	// autoscale target (Request.Spawned) is refused otherwise (ErrNotNeeded).
	Wanted func() bool
	// Heat, when set, is how written a zone has been lately: a granular handoff
	// copies and flips its most written units first (FLIP-UNIT).
	Heat func(tree.Key) int64
	// FlipUnitZones and FlipUnitsInFlight bound each unit of a handoff: zones
	// per unit and units side by side. Zero adapts unit size smoothly around
	// flipUnitHoldGoal (16..2048 zones, starting at 64) with 1 unit in flight.
	FlipUnitZones, FlipUnitsInFlight int
	// Spawned marks this node's own join requests (see Request.Spawned).
	Spawned bool
	// ReplicaMachine names a holder's machine for R(z); nil uses the host's
	// address without its port (machineOf).
	ReplicaMachine func(causal.Holder) string
	// ReplicateWrites makes a write wait, at most ackTimeout, for one other
	// member of its R(z) to hold it, and say so in Durability (ACK-1).
	ReplicateWrites bool
	// SuspectTimeout is the silence after which a replica enters fallback for
	// an owner (T_suspect, default 3s matching convergent.DefaultConfig).
	SuspectTimeout time.Duration
	// Now, when set, overrides time.Now for deterministic suspicion tests.
	Now           func() time.Time
	ownerHeardMu  sync.Mutex
	ownerHeard    map[string]time.Time
	shadowAckedMu sync.Mutex
	shadowAcked   map[string]map[string]uint64
	// cutoverMu guards active per-zone freeze barriers so writes hitting
	// ErrFrozen during a local flipUnit wait briefly and forward cleanly
	// instead of returning an immediate 503.
	cutoverMu sync.Mutex
	cutovers  map[tree.Key]chan struct{}
	// installedMu tracks recently installed zones until their first local
	// write ACK (metrics.Handoffs.InstallToFirstWrite). installedCount keeps
	// steady-state writes lock-free when no zones are pending observation.
	installedCount atomic.Int64
	installedMu    sync.Mutex
	installedAt    map[tree.Key]time.Time
}

// Close cancels and joins handoff and Knowledge workers before Store.Close.
// Cancellation preserves durable transfer fences for recovery after restart.
func (s *Service) Close() {
	s.jobs.close()
	s.knowledge.close()
}

const installedTrackLimit = 65536

func (s *Service) noteZonesInstalled(transfers []causal.ZoneTransfer, at time.Time) {
	if len(transfers) == 0 {
		return
	}
	s.installedMu.Lock()
	if s.installedAt == nil {
		s.installedAt = make(map[tree.Key]time.Time, len(transfers))
	}
	for _, tr := range transfers {
		if len(s.installedAt) >= installedTrackLimit {
			break
		}
		k := tr.Zone.Key()
		if _, exists := s.installedAt[k]; !exists {
			s.installedAt[k] = at
		}
	}
	s.installedCount.Store(int64(len(s.installedAt)))
	s.installedMu.Unlock()
}

func (s *Service) observeInstalledFirstWrite(record storage.Record) {
	if s.installedCount.Load() == 0 {
		return
	}
	zone, err := tree.NewZoneKey(record.Collection, record.Location)
	if err != nil {
		return
	}
	k := zone.Key()
	s.installedMu.Lock()
	at, ok := s.installedAt[k]
	if ok {
		delete(s.installedAt, k)
		s.installedCount.Store(int64(len(s.installedAt)))
	}
	s.installedMu.Unlock()
	if ok {
		metrics.Handoffs.InstallToFirstWrite.Observe(time.Since(at))
	}
}

func (s *Service) Knowledge(frontier causal.Frontier) (Knowledge, error) {
	root, genesis, delta, err := s.Store.CausalKnowledge(frontier)
	delta.ZoneTransfers = gossipedZoneTransfers(delta)
	return Knowledge{Root: root, Genesis: genesis, Delta: delta}, err
}

// gossipedZoneTransfers keeps the zone transfers other nodes need: those cited
// by an activation's zone proof (ACT-1). Every other per-zone transfer is a
// fact between its source and its receiver, which both persist it
// (ZONE-GOSSIP-1, docs/protocol/zone-transfer-scope.md). Gossiping them all
// made the bundle O(zones moved) during a split, re-sent on every call.
func gossipedZoneTransfers(delta causal.TopologyDelta) []causal.ZoneTransfer {
	if len(delta.ZoneTransfers) == 0 {
		return nil
	}
	type citation struct {
		to                   causal.Holder
		collection, location string
	}
	cited := map[citation]bool{}
	for _, a := range delta.Activations {
		for _, zone := range a.ZoneProof {
			cited[citation{a.Holder, zone.Collection, zone.Location}] = true
		}
	}
	var out []causal.ZoneTransfer
	for _, z := range delta.ZoneTransfers {
		if cited[citation{z.To, z.Zone.Collection, z.Zone.Location}] {
			out = append(out, z)
		}
	}
	return out
}

func (s *Service) merge(k *Knowledge) error {
	if k == nil {
		return nil
	}
	// Every piggybacked knowledge goes through here; the cached control snapshot
	// avoids decoding the whole durable state once per request.
	root, genesis, err := s.Store.CausalIdentity()
	if err != nil {
		return err
	}
	if root != k.Root || genesis != k.Genesis {
		return storage.ErrWrongCluster
	}
	return s.Store.MergeCausal(k.Delta)
}
func (s *Service) call(ctx context.Context, host string, request Request) (Response, error) {
	return s.exchangeKnowledge(ctx, host, request)
}

// Write uses the local causal view as a routing hint and addresses the current
// physical placement directly. Handle still verifies durable authority and can
// forward a stale route without granting authority to the stale destination.
func (s *Service) Write(ctx context.Context, requestID string, record storage.Record) (Response, error) {
	holder, err := s.WriteTarget(record)
	if err != nil {
		return Response{}, err
	}
	return s.Exchange(ctx, holder.Host, Request{Kind: "write", RequestID: requestID, Record: &record, AsyncKnowledge: true})
}

// WriteTarget resolves the physical holder this node would address for a
// record: the XOR owner in the local causal view and its current placement.
// It is a routing hint; only the target's durable authority may ACK.
func (s *Service) WriteTarget(record storage.Record) (causal.Holder, error) {
	zone, err := tree.NewZoneKey(record.Collection, record.Location)
	if err != nil {
		return causal.Holder{}, err
	}
	replica, err := s.Store.CausalRouting()
	if err != nil {
		return causal.Holder{}, err
	}
	return replica.Route(zone.ID)
}

// Exchange handles a request locally when host is this holder, otherwise it
// calls the remote host with piggybacked knowledge.
func (s *Service) Exchange(ctx context.Context, host string, request Request) (Response, error) {
	if host == "" || host == s.Self.Host {
		return s.Handle(ctx, request)
	}
	return s.call(ctx, host, request)
}

// Handle includes topology and authority knowledge even with a stale-route
// refusal. Data installation is never a side effect of merely merging it.
func (s *Service) Handle(ctx context.Context, request Request) (out Response, err error) {
	// Inventories have one compact protocol, not a legacy metadata-carry mode.
	if inventoryRPC(request.Kind) && (request.Page == nil || request.Knowledge != nil || request.KnowledgeVersion != (causal.Digest{}) || request.KnowledgeBase != (causal.Digest{})) {
		return out, causal.ErrConflict
	}
	var acceptStart time.Time
	if request.Kind == "write" {
		acceptStart = time.Now()
	}
	accepted, missing, err := s.acceptKnowledge(ctx, request)
	if request.Kind == "write" {
		metrics.Writes.AcceptKnowledge.Observe(time.Since(acceptStart))
	}
	if err != nil {
		return Response{NeedKnowledge: missing, KnowledgeDeltas: true}, err
	}
	// Release decoded knowledge immediately so handlers waiting on diskBatch
	// or cutover barriers do not pin hundreds of KB of structs in heap.
	request.Knowledge = nil
	defer func() {
		out.AcceptedKnowledge = accepted
		out.KnowledgeDeltas = true
		compact := inventoryRPC(request.Kind) || request.AsyncKnowledge && (request.Kind == "write" || request.Kind == "mirror" || request.Kind == "preload" || request.Kind == KindAdmitCollection || summaryRPC(request.Kind) || (request.Kind == "handoff" && request.Subdivide) || request.Kind == "stage-zone" || request.Kind == "install-zone" || request.Kind == "stage" || request.Kind == "install")
		out.AsyncKnowledge = compact
		if compact && (summaryRPC(request.Kind) || inventoryRPC(request.Kind)) {
			return
		}
		if compact || (request.Kind == "write" && err == nil && (out.AppliedBy == s.Self || request.Hops > 0)) {
			// KNOW-LAZY: a write applied here, or any inter-node relayed write
			// (Hops > 0), never attaches the full knowledge bundle to its
			// reply. When a relaying peer's KnownKnowledge differs from ours,
			// flag KnowledgeStale so it syncs asynchronously via one
			// deduplicated exchange RPC instead of repeating the bundle on
			// every write response. Edge callers (Hops == 0, e.g. mesh.Writer)
			// without AsyncKnowledge still receive Knowledge below to reroute.
			if compact || request.Hops > 0 {
				v, stale, e := s.knowledgeHint()
				out.KnowledgeStale = e != nil || stale || v != request.KnownKnowledge
			}
			return
		}
		packet, e := s.respondKnowledgePacket(ctx, request.KnownKnowledge, request.KnowledgeDeltas)
		if packet.body != nil {
			out.Knowledge = *packet.body
		}
		out.KnowledgeVersion, out.KnowledgeBase = packet.version, packet.base
		if err == nil {
			err = e
		}
	}()

	if request.AsyncKnowledge && summaryRPC(request.Kind) {
		routing, e := s.Store.CausalRouting()
		if e != nil {
			return out, e
		}
		out.RoutingDigest = routing.RoutingDigest()
		if request.RoutingDigest != (causal.Digest{}) && request.RoutingDigest != out.RoutingDigest {
			return out, causal.ErrDependency
		}
	}
	switch request.Kind {
	case "exchange":
		return out, nil
	case KindColdPin:
		if request.Cold == nil {
			return out, causal.ErrConflict
		}
		c := request.Cold
		pin, e := s.Store.PinColdSurvivor(c.Operation, c.Source, storage.ColdOffer{Bytes: c.Bytes, MaxCombinedFraction: c.MaxCombinedFraction, Items: c.Items, MaxItems: c.MaxItems})
		if e != nil {
			return out, e
		}
		out.ColdPin = &pin
		status, e := s.Store.ColdStatus()
		out.ColdDirty = hot(status.Activity, pin.Activity, c.HeatBudget)
		return out, e
	case KindColdCheck:
		if request.Cold == nil {
			return out, causal.ErrConflict
		}
		status, e := s.Store.ColdStatus()
		if e != nil {
			return out, e
		}
		if status.Pin == nil || status.Pin.Operation != request.Cold.Operation || status.Pin.Source != request.Cold.Source {
			return out, storage.ErrNotReady
		}
		out.ColdPin = status.Pin
		out.ColdDirty = hot(status.Activity, status.Pin.Activity, request.Cold.HeatBudget)
		return out, nil
	case KindColdRelease:
		if request.Cold == nil {
			return out, causal.ErrConflict
		}
		return out, s.Store.ReleaseColdPin(request.Cold.Operation, request.Cold.Source)
	case KindColdWitness:
		if request.Cold == nil || request.Retirement == nil {
			return out, causal.ErrConflict
		}
		return out, s.Store.WitnessColdRetirement(request.Cold.Operation, request.Cold.Source, *request.Retirement)
	case KindSummaryContribute, KindSummaryGet:
		return out, nil
	case KindAdmitCollection, KindGetCollection:
		return s.handleCollection(request, out)
	case KindInventoryPrefix, "inventory":
		if request.Target != (causal.Holder{}) && request.Target != s.Self {
			return out, storage.ErrNotReady
		}
		var query *tree.ZoneKey
		if request.Kind == KindInventoryPrefix {
			query = &request.Zone
		}
		var page storage.InventoryPage
		out.Inventory, page, err = s.Store.CausalInventoryPage(ctx, query, *request.Page)
		if err == nil {
			out.Page = &page
			out.Referrals = page.Referrals
			return out, nil
		}
		if request.Page.Delegated {
			return out, err // never bounced back: the asker is following referrals
		}
		return s.readFromSource(ctx, request, out, err)
	case "write":
		return s.handleWrite(ctx, request)
	case "move-host":
		return out, s.MoveTo(ctx, request.Target)
	case "handoff":
		state, e := s.Store.CausalState()
		if e != nil {
			return out, e
		}
		moving := state.Moving != nil && *state.Moving == request.Target && request.Target.VNode == s.Self.VNode
		if _, replay := state.Transfers[request.Operation]; !replay && !moving {
			replica, e := state.Replica()
			if e != nil {
				return out, e
			}
			view := replica.Current()
			if request.TargetVNode.Name != request.Target.VNode {
				return out, causal.ErrConflict
			}
			if replica.IsRetired(request.TargetVNode.Name) {
				return out, causal.ErrConflict
			}
			if !view.HasName(request.TargetVNode.Name) {
				if request.Spawned && s.Wanted != nil && !s.Wanted() {
					return out, ErrNotNeeded
				}
				if e := view.Add(request.TargetVNode.Name, request.TargetVNode.ID); e != nil {
					return out, e
				}
			}
			cell, e := tree.Cell(view, request.Target.VNode)
			if e != nil {
				return out, e
			}
			overlap, ok := cell.Intersect(request.Region)
			if !ok || overlap != request.Region {
				return out, causal.ErrConflict
			}
		}
		return out, s.handoffAsync(ctx, request, handoffWait)
	case "preload":
		if request.Transfer == nil {
			return out, causal.ErrConflict
		}
		out.Progress, err = s.Store.PreloadCausal(*request.Transfer)
		return out, err
	case KindShadowSeqs, KindShadowPreload, KindShadowMirror:
		return s.handleShadow(request)
	case KindFallbackWrite, KindFallbackRepair, KindOwnerHeartbeat, KindDegradedRead:
		return s.handleFallback(request)
	case "mirror":
		if len(request.Batch) > 0 {
			return out, s.Store.MirrorBatch(request.Operation, request.Batch)
		}
		return out, s.Store.Mirror(request.Operation, request.Zone, request.Mutations)
	case "stage":
		if request.Transfer == nil {
			return out, causal.ErrConflict
		}
		return out, s.Store.StageCausal(*request.Transfer)
	case "stage-zone":
		if len(request.Seals) > 0 {
			return out, s.Store.CertifyZones(request.Operation, request.Owner.VNode, request.Seals)
		}
		if request.Transfer == nil || len(request.Transfer.Snapshots) == 0 {
			return out, causal.ErrConflict
		}
		return out, s.Store.StageZones(request.Operation, request.Transfer.Certificate.From.VNode, request.Transfer.Snapshots)
	case "install":
		if request.Certificate == nil {
			return out, causal.ErrConflict
		}
		started := time.Now()
		err := s.Store.InstallCausal(*request.Certificate)
		// One line per install: a large region is one write transaction and
		// holds every reader of this store meanwhile.
		slog.Info("install", "op", request.Certificate.Operation, "seconds", time.Since(started).Seconds(), "error", err)
		if err != nil {
			return out, err
		}
		metrics.Handoffs.Taken.Add(1)
		return out, nil
	case "install-zone":
		transfers := request.ZoneTransfers
		if len(transfers) == 0 && request.ZoneTransfer != nil {
			transfers = []causal.ZoneTransfer{*request.ZoneTransfer}
		}
		if len(transfers) == 0 {
			return out, causal.ErrConflict
		}
		if err = s.Store.InstallZones(request.Operation, transfers); err != nil {
			return out, err
		}
		s.noteZonesInstalled(transfers, time.Now())
		if err = s.publishActivation(); err != nil {
			return out, fmt.Errorf("activate: %w", err)
		}
		return out, nil
	default:
		return out, fmt.Errorf("unknown mesh operation %q", request.Kind)
	}
}

// Sync performs active anti-entropy even when clients send no requests. A failed
// peer does not erase any local knowledge and can be retried after a partition.
func (s *Service) Sync(ctx context.Context, hosts []string) error {
	var peers []string
	for _, host := range hosts {
		if host != s.Self.Host {
			peers = append(peers, host)
		}
	}
	var failures []error
	for i, host := range peers {
		peerCtx, cancel := ctx, func() {}
		if deadline, ok := ctx.Deadline(); ok {
			if left := time.Until(deadline); left > 0 {
				peerCtx, cancel = context.WithTimeout(ctx, left/time.Duration(len(peers)-i))
			}
		}
		_, err := s.call(peerCtx, host, Request{Kind: "exchange"})
		cancel()
		if err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}
func (s *Service) Join(ctx context.Context) error {
	s.join.Lock()
	defer s.join.Unlock()
	if err := s.resumeIncoming(ctx); err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		state, err := s.Store.CausalState()
		if err != nil {
			return err
		}
		replica, err := state.Replica()
		if err != nil {
			return err
		}
		if replica.IsRetired(s.VNode.Name) {
			return storage.ErrNotOwner
		}
		if cold, err := s.Store.ColdStatus(); err != nil {
			return err
		} else if cold.Drain != nil {
			return storage.ErrReceiverClosed
		}
		base := replica.Current()
		active := base.HasName(s.VNode.Name)
		next := base
		if !active {
			plan := protocol.TopologyPlan{BaseDigest: base.Digest, Reason: protocol.ReasonRegionalAdd, Add: []tree.VNodeDescriptor{s.VNode}}
			validated, err := protocol.ValidatePlan(base, plan, nil)
			if err != nil {
				return err
			}
			next = validated.Next
		}
		region, err := tree.Cell(next, s.VNode.Name)
		if err != nil {
			return err
		}
		authority, err := state.Authority()
		if err != nil {
			return err
		}
		var coverage []tree.Region
		for _, token := range state.Installed {
			grant, e := authority.Grant(token)
			if e != nil {
				return e
			}
			if grant.Holder == s.Self {
				coverage = append(coverage, grant.Region)
			}
		}
		installed, err := s.Store.InstalledZones()
		if err != nil {
			return err
		}
		for _, z := range installed {
			coverage = append(coverage, tree.Point(z.ID))
		}
		if tree.CoversRegions(region, coverage) {
			if !active {
				if err := s.publishActivation(); err != nil {
					return err
				}
			}
			return s.finishJoin(ctx)
		}
		if !active && causal.Reaches(region, coverage) {
			// Part of the cell is installed: route now, keep acquiring below.
			if err := s.publishActivation(); err != nil {
				return err
			}
		}
		leaves, err := authority.Leaves(region)
		if err != nil {
			return err
		}
		var pending []Request
		for _, token := range leaves {
			grant, e := authority.Grant(token)
			if e != nil {
				return e
			}
			if grant.Holder == s.Self {
				continue
			}
			part, _ := grant.Region.Intersect(region)
			operation := fmt.Sprintf("handoff:%x", causal.Hash(struct {
				Token  causal.Token
				Target causal.Holder
				Region tree.Region
			}{token, s.Self, part}))
			pending = append(pending, Request{Kind: "handoff", Subdivide: true, Operation: operation, Token: token, Region: part, Target: s.Self, TargetVNode: s.VNode, Host: grant.Holder.Host})
		}
		// Each donor copies and completes its own region independently. The
		// first installed zone activates this vnode; regions not installed yet
		// keep forwarding writes to their durable holder.
		progressed := len(pending) > 0
		failures := make([]error, len(pending))
		var wait sync.WaitGroup
		for i, request := range pending {
			wait.Go(func() {
				_, err := s.joinHandoff(ctx, request)
				// A pending answer joins the donor's existing background job.
				for errors.Is(err, ErrHandoffPending) && ctx.Err() == nil {
					select {
					case <-ctx.Done():
						err = ctx.Err()
					case <-time.After(time.Second):
						_, err = s.joinHandoff(ctx, request)
					}
				}
				if errors.Is(err, storage.ErrConflict) || errors.Is(err, causal.ErrConflict) || errors.Is(err, causal.ErrDependency) {
					state, e := s.Store.CausalState()
					if e == nil {
						if _, started := state.Transfers[request.Operation]; !started {
							return
						}
					}
				}
				if err == nil {
					err = s.publishActivation()
				}
				failures[i] = err
			})
		}
		wait.Wait()
		if err := errors.Join(failures...); err != nil {
			return err
		}
		if !progressed {
			return fmt.Errorf("%w: no donor leaves for %s", storage.ErrNotReady, s.VNode.Name)
		}
		// The data size determines the number of pieces, not a fixed retry
		// ceiling. Stale/no-op conflicts must still yield and respect context.
		latest, err := s.Store.CausalRouting()
		if err != nil {
			return err
		}
		if latest.FactsDigest() == state.Knowledge {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
}

// joinHandoff keeps per-grain jobs and pending polls off global Knowledge.
// A stale proof/view is repaired before retrying through the legacy full path.
func (s *Service) joinHandoff(ctx context.Context, request Request) (Response, error) {
	out, err := s.exchangePrepared(ctx, request.Host, request)
	if errors.Is(err, causal.ErrDependency) || errors.Is(err, causal.ErrConflict) || errors.Is(err, storage.ErrConflict) {
		request.AsyncKnowledge = false
		return s.call(ctx, request.Host, request)
	}
	return out, err
}

// finishJoin preserves the convergence barrier once per donor after installed
// coverage, rather than resending global topology for every small region.
// Incoming durable receipts recover this donor set after a caller restart.
func (s *Service) finishJoin(ctx context.Context) error {
	state, err := s.Store.CausalState()
	if err != nil {
		return err
	}
	donors := map[string]bool{}
	for _, tr := range state.Transfers {
		c := tr.Certificate
		if tr.Installed && len(c.Outputs) > 0 && c.Outputs[0].Holder == s.Self && c.From != s.Self {
			donors[c.From.Host] = true
		}
	}
	for host := range donors {
		if _, err := s.call(ctx, host, Request{Kind: "exchange"}); err != nil {
			return err
		}
	}
	return nil
}

// publishActivation records this vnode as active once at least one installed
// grant meets its XOR cell. It is idempotent: an active vnode publishes nothing.
func (s *Service) publishActivation() error {
	s.activationMu.Lock()
	defer s.activationMu.Unlock()
	// Called after every install-zone batch: once active, answer from the
	// cached routing view instead of decoding the whole durable state, which
	// grows with the transfer (REM-87).
	if routing, err := s.Store.CausalRouting(); err == nil && routing.Current().HasName(s.VNode.Name) {
		return nil
	}
	state, err := s.Store.CausalState()
	if err != nil {
		return err
	}
	replica, err := state.Replica()
	if err != nil {
		return err
	}
	view := replica.Current()
	if view.HasName(s.VNode.Name) {
		return nil
	}
	for _, rec := range replica.DeltaSince(nil).Activations {
		if rec.VNode.Name == s.VNode.Name {
			return nil
		}
	}
	if err := view.Add(s.VNode.Name, s.VNode.ID); err != nil {
		return err
	}
	cell, err := tree.Cell(view, s.VNode.Name)
	if err != nil {
		return err
	}
	authority, err := state.Authority()
	if err != nil {
		return err
	}
	var proof []causal.Token
	var zoneProof []causal.ZoneRef
	var regions []tree.Region
	for _, token := range state.Installed {
		grant, e := authority.Grant(token)
		if e != nil {
			return e
		}
		if grant.Holder != s.Self {
			continue
		}
		if _, meets := cell.Intersect(grant.Region); !meets {
			continue
		}
		proof = append(proof, token)
		regions = append(regions, grant.Region)
	}
	// One piece meeting the cell is enough (ACT-1). A cited zone transfer is
	// gossiped with the activation (ZONE-GOSSIP-1), so cite at most one, and
	// none when an installed grant already meets the cell. The transfer itself
	// is a local row (XFER-KEYS-1): MergeCausal adds it with the record.
	if len(proof) == 0 {
		var cite *tree.ZoneKey
		installed, err := s.Store.InstalledZones()
		if err != nil {
			return err
		}
		for _, zone := range installed {
			if !cell.Contains(zone.ID) {
				continue
			}
			if cite == nil || zone.Compare(*cite) < 0 {
				cite = &zone
			}
		}
		if cite != nil {
			zoneProof = append(zoneProof, *cite)
			regions = append(regions, tree.Point(cite.ID))
		}
	}
	if !causal.Reaches(cell, regions) {
		return nil
	}
	// No dependency frontier: its proof meets the cell in the local view, and
	// a cell only grows when vnodes are removed from a view, so it meets the
	// cell against the root alone, which is what an empty context validates.
	// The record stays constant-size instead of growing with the cluster.
	record := causal.ActivationRecord{VNode: s.VNode, Holder: s.Self, Op: causal.Dot{Actor: s.Self.Storage, Sequence: replica.Frontier()[s.Self.Storage] + 1}, Proof: proof, ZoneProof: zoneProof}
	if err := s.Store.MergeCausal(causal.TopologyDelta{Activations: []causal.ActivationRecord{record}}); err != nil {
		return err
	}
	if s.Activated != nil {
		s.Activated()
	}
	return nil
}

// Query requires a stable authority graph across its shard observations. It
// refuses partial data during cutover instead of treating an absent shard as 0.
// Query returns the complete causal inventory. Prefix reads share its authority
// coverage and retry contract, but do not transfer unrelated records.
func (s *Service) Query(ctx context.Context) ([]storage.Snapshot, error) {
	return s.query(ctx, Request{Kind: "inventory"})
}

// Rebalance reconciles current authority with converged geometry. Concurrent
// ADDs may have acquired a larger cell against an earlier causal frontier.
// Each correction still consumes a donor token; gossip never moves data alone.
func (s *Service) Rebalance(ctx context.Context) error {
	state, err := s.Store.CausalState()
	if err != nil {
		return err
	}
	if state.Moving != nil {
		return nil
	}
	if cold, err := s.Store.ColdStatus(); err != nil {
		return err
	} else if cold.Drain != nil {
		return nil
	}
	replica, err := state.Replica()
	if err != nil {
		return err
	}
	view := replica.Current()
	if !view.HasName(s.VNode.Name) {
		return nil
	}
	region, err := tree.Cell(view, s.VNode.Name)
	if err != nil {
		return err
	}
	authority, err := state.Authority()
	if err != nil {
		return err
	}
	leaves, err := authority.Leaves(region)
	if err != nil {
		return err
	}
	for _, token := range leaves {
		grant, err := authority.Grant(token)
		if err != nil {
			return err
		}
		if grant.Holder.VNode == s.VNode.Name {
			continue
		}
		part, _ := grant.Region.Intersect(region)
		operation := fmt.Sprintf("handoff:%x", causal.Hash(struct {
			Token  causal.Token
			Target causal.Holder
			Region tree.Region
		}{token, s.Self, part}))
		if _, err = s.call(ctx, grant.Holder.Host, Request{Kind: "handoff", Operation: operation, Token: token, Region: part, Target: s.Self, TargetVNode: s.VNode, Spawned: s.Spawned}); err != nil {
			if errors.Is(err, ErrHandoffPending) {
				continue // the donor's job is still streaming; the next tick asks again
			}
			return err
		}
	}
	return nil
}

// Resume completes persisted source decisions, including a lost receiver ACK.
// No timeout reopens a frozen region and no successor can be replaced.
func (s *Service) Resume(ctx context.Context) error {
	cold, err := s.Store.ColdStatus()
	if err != nil {
		return err
	}
	if cold.Drain != nil && !cold.Drain.Witnessed {
		return s.ResumeCold(ctx)
	}
	if err := s.resumeIncoming(ctx); err != nil {
		return err
	}
	state, err := s.Store.CausalState()
	if err != nil {
		return err
	}
	replica, _ := state.Replica()
	// One transfer that cannot progress (its receiver is down or slow) must
	// not hold back the others: each is resumed, and the errors are joined
	// (REM-88).
	var failures []error
	for id, transfer := range state.Transfers {
		if transfer.Installed {
			// Collection (source bytes, per-zone rows on both sides) is batched
			// and may have been cut by a restart.
			if err := s.Store.CollectTransferred(id); err != nil {
				failures = append(failures, err)
			}
			continue
		}
		if transfer.Certificate.From != s.Self {
			continue
		}
		target := transfer.Certificate.Outputs[0]
		if !transfer.Emitted && replica != nil && replica.IsRetired(target.Holder.VNode) {
			if err := s.Store.AbortCausal(id); err == nil {
				metrics.HandoffEnded(id, true)
				continue
			}
		}
		// This path resumes the exact persisted operation; it does not replan it
		// against a newer topology and cannot create an alternate successor.
		if _, err := s.Handle(ctx, Request{Kind: "handoff", Operation: id, Token: transfer.Certificate.Previous, Target: target.Holder, Region: target.Region}); err != nil {
			failures = append(failures, fmt.Errorf("resume %s: %w", id, err))
		}
	}
	if err := errors.Join(failures...); err != nil {
		return err
	}
	if state.Moving != nil {
		replica, err := state.Replica()
		if err != nil {
			return err
		}
		placement, _, err := replica.Placement(s.VNode.Name)
		if err != nil {
			return err
		}
		if placement == s.Self {
			return s.MoveTo(ctx, *state.Moving)
		}
	}
	// Checkpointing is maintenance, never part of a frozen transfer.
	if err := s.Store.CompactAuthority(ctx); err != nil && !errors.Is(err, storage.ErrNotReady) && !errors.Is(err, storage.ErrReadChanged) && !errors.Is(err, causal.ErrDependency) {
		return err
	}
	return nil
}

func (s *Service) MoveTo(ctx context.Context, target causal.Holder) error {
	if err := s.Store.BeginCausalMove(target); err != nil {
		return err
	}
	state, err := s.Store.CausalState()
	if err != nil {
		return err
	}
	authority, err := state.Authority()
	if err != nil {
		return err
	}
	leaves, err := authority.Leaves(tree.Region{})
	if err != nil {
		return err
	}
	for _, token := range leaves {
		grant, err := authority.Grant(token)
		if err != nil {
			return err
		}
		if grant.Holder != s.Self {
			continue
		}
		operation := fmt.Sprintf("move-token:%x", causal.Hash(struct {
			Token  causal.Token
			Target causal.Holder
		}{token, target}))
		for {
			_, err := s.Handle(ctx, Request{Kind: "handoff", Operation: operation, Token: token, Region: grant.Region, Target: target, TargetVNode: s.VNode})
			if errors.Is(err, ErrHandoffPending) && ctx.Err() == nil {
				continue // the job goes on; wait for it again
			}
			if err != nil {
				return err
			}
			break
		}
	}
	if _, err := s.Store.PublishCausalMove(); err != nil {
		return err
	}
	_, err = s.call(ctx, target.Host, Request{Kind: "exchange"})
	return err
}

// ReceiveMove resumes through the old physical holder. The vnode identity and
// routing geometry remain unchanged throughout the placement chain.
func (s *Service) ReceiveMove(ctx context.Context, source string) error {
	_, err := s.call(ctx, source, Request{Kind: "move-host", Target: s.Self})
	return err
}

// readFromSource answers a read this disk cannot serve yet because a transfer
// to it is not installed: its source still holds the rows and serves them
// (storage readableIn), so the read goes there instead of being refused.
func (s *Service) readFromSource(ctx context.Context, request Request, out Response, err error) (Response, error) {
	if !errors.Is(err, storage.ErrNotReady) || request.Hops >= MaxWriteHops {
		return out, err
	}
	region := tree.Region{}
	if request.Kind == KindInventoryPrefix {
		region = tree.PrefixRegion(request.Zone)
	}
	source, ok, e := s.Store.IncomingSource(region)
	if e != nil || !ok || source == s.Self {
		return out, err
	}
	request.Hops++
	if request.Page != nil {
		request.Target = source
	}
	reply, callErr := s.call(ctx, source.Host, request)
	if callErr == nil {
		// Read this disk directly as well: it may already hold installed points
		// or need other incoming sources than the one serving this first page.
		reply.Referrals = append(reply.Referrals, s.Self)
	}
	return reply, callErr
}

func (s *Service) handoff(ctx context.Context, request Request) error {
	unlock, err := s.handoffTokens.acquire(ctx, request.Token)
	if err != nil {
		return err
	}
	defer unlock()
	// Journal: one line per attempt start and end, never per write.
	attempt, started := metrics.HandoffStarted(request.Operation, request.Target.VNode), time.Now()
	slog.Info("handoff start", "op", request.Operation, "warm", request.Warm, "attempt", attempt, "target", request.Target.VNode)
	err = s.handoffLocked(ctx, request)
	metrics.HandoffEnded(request.Operation, handoffOver(err, request.Warm))
	slog.Info("handoff end", "op", request.Operation, "warm", request.Warm, "attempt", attempt, "seconds", time.Since(started).Seconds(), "error", err)
	if err != nil || !request.Warm {
		// A failure may leave the receiver behind what was recorded; the
		// next attempt asks it again. A finished handoff needs nothing more.
		s.jobs.forget(request.Operation)
	}
	if err == nil && !request.Warm {
		metrics.Handoffs.Given.Add(1)
	}
	return err
}

// handoffOver reports that an operation will not run again: it finished,
// or it conflicts with committed state (another operation took its token or
// its target first), which no retry can change. Before, such an operation
// stayed "open" in the metrics forever and the sentinel took it for a stuck
// transfer.
func handoffOver(err error, warm bool) bool {
	return err == nil && !warm || errors.Is(err, storage.ErrConflict)
}

func (s *Service) handoffLocked(ctx context.Context, request Request) error {
	metrics.HandoffPhase(request.Operation, "capture")
	state, err := s.Store.CausalState()
	if err != nil {
		return err
	}
	if !request.Warm {
		for id, pending := range state.Transfers {
			c := pending.Certificate
			if id == request.Operation || pending.Installed || c.From != s.Self || c.Previous != request.Token {
				continue
			}
			if len(c.Outputs) == 0 {
				continue
			}
			target := c.Outputs[0]
			err := s.handoffLocked(ctx, Request{Kind: "handoff", Operation: id, Token: c.Previous, Target: target.Holder, Region: target.Region})
			s.jobs.forget(id)
			metrics.HandoffEnded(id, handoffOver(err, false))
			if err != nil {
				return err
			}
			return storage.ErrConflict
		}
	}
	// Complete a bounded piece of geometric authority before asking for the
	// remainder. Point flips alone do not unload a stream of fresh addresses.
	// Resume the persisted choice exactly: recomputing it after a crash would
	// change an operation's certificate and break idempotence.
	if !request.Warm && request.Subdivide {
		if old, ok := state.Transfers[request.Operation]; ok {
			c := old.Certificate
			if c.Previous != request.Token || len(c.Outputs) == 0 || c.Outputs[0].Holder != request.Target {
				return storage.ErrConflict
			}
			chosen := c.Outputs[0].Region
			if overlap, ok := request.Region.Intersect(chosen); !ok || overlap != chosen {
				return storage.ErrConflict
			}
			request.Region = chosen
		} else {
			request.Region, err = s.Store.HandoffGrain(ctx, request.Region, handoffGrainZones)
			if err != nil {
				return err
			}
		}
	}
	var offer storage.CausalTransfer
	if request.Warm {
		offer, err = s.Store.CaptureCausal(request.Operation, request.Token, request.Target, request.Region)
	} else {
		offer, err = s.Store.BeginCausal(ctx, request.Operation, request.Token, request.Target, request.Region)
	}
	if err != nil {
		return fmt.Errorf("capture: %w", err)
	}
	if offer.Installed {
		return nil
	}
	abortIfClosed := func(err error) error {
		if errors.Is(err, storage.ErrReceiverClosed) {
			if abortErr := s.Store.AbortCausal(request.Operation); abortErr == nil {
				return storage.ErrConflict
			}
		}
		return err
	}
	if offer.Granular && !offer.Frozen && !offer.ZonesFrozen && !request.Warm {
		// Prepare once, before ANY new zone/region fence. Late-zone drains and
		// frozen retries reuse these persisted dependencies without another
		// global exchange in their no-writer window.
		metrics.HandoffPhase(request.Operation, "prepare-knowledge")
		if request.Subdivide {
			// The joiner selected this token from its durable proof graph.
			// Verify that precondition without exporting unrelated topology.
			// Old peers and missing dependencies use one pre-fence full sync.
			prepared := wireTransfer(offer)
			_, err = s.exchangePrepared(ctx, request.Target.Host, Request{Kind: "preload", Transfer: &prepared})
			if errors.Is(err, causal.ErrDependency) || errors.Is(err, causal.ErrConflict) || errors.Is(err, storage.ErrConflict) {
				_, err = s.call(ctx, request.Target.Host, Request{Kind: "exchange"})
			}
		} else {
			_, err = s.call(ctx, request.Target.Host, Request{Kind: "exchange"})
		}
		if err != nil {
			return abortIfClosed(fmt.Errorf("prepare-zone-knowledge: %w", err))
		}
	}
	// The receiver's progress per zone, kept across rounds and retries of this
	// handoff so each lot resends only what the receiver lacks.
	known := s.jobs.progress(request.Operation)

	if !offer.Frozen && (request.Warm || len(offer.Snapshots) == 0) {
		if err := s.copyAndMirror(ctx, offer, known); err != nil {
			return abortIfClosed(err)
		}
		if request.Warm {
			return nil
		}
	}
	// Drain late-born zones while the donor stays writable. Stop warm-draining
	// once a large late tail stops shrinking or after maxWarmCloseDrains rounds
	// so rapid new-zone creation closes cleanly instead of snowballing.
	const maxWarmCloseDrains = 6
	prevMoved := -1
	for drain := 0; ; drain++ {
		metrics.HandoffPhase(request.Operation, "resume-installs")
		if err = s.resumeZoneInstalls(ctx, offer); err != nil {
			return abortIfClosed(err)
		}
		var moved int
		moved, err = s.transferZones(ctx, request.Operation, known)
		if err != nil {
			if errors.Is(err, storage.ErrReceiverClosed) {
				return abortIfClosed(err)
			}
			return fmt.Errorf("transfer-zones: %w", err)
		}
		if drain >= maxWarmCloseDrains || (drain >= 2 && moved > flipUnitZones && moved >= prevMoved*3/4) {
			offer, err = s.Store.ForceFreezeRegion(request.Operation)
			break
		}
		prevMoved = moved
		offer, err = s.Store.FreezeRegion(request.Operation)
		if !errors.Is(err, storage.ErrNotReady) || ctx.Err() != nil {
			break
		}
	}
	if err != nil {
		return fmt.Errorf("freeze-region: %w", err)
	}
	if _, err = s.transferZones(ctx, request.Operation, known); err != nil {
		if errors.Is(err, storage.ErrReceiverClosed) {
			return abortIfClosed(err)
		}
		return fmt.Errorf("transfer-stragglers: %w", err)
	}
	if offer.Granular {
		metrics.HandoffPhase(request.Operation, "seal-region")
		offer, err = s.Store.SealCausalRegion(request.Operation)
		if err != nil {
			return fmt.Errorf("seal-region: %w", err)
		}
	}
	// The receiver acknowledged the install of the zones that flipped one by
	// one; the region stage carries the others only (regionDigest).
	zones, err := s.Store.TransferZones(request.Operation)
	if err != nil {
		return fmt.Errorf("zone-states: %w", err)
	}
	flipped := make(map[tree.ZoneKey]bool, len(zones))
	for _, st := range zones {
		flipped[st.Zone] = st.Acked
	}
	stragglers := offer.Snapshots[:0:0]
	for _, snap := range offer.Snapshots {
		if !flipped[snap.Zone] {
			stragglers = append(stragglers, snap)
		}
	}
	offer.Snapshots = stragglers
	if len(offer.Snapshots) > 0 {
		if err = s.copyAndMirror(ctx, offer, known); err != nil {
			if errors.Is(err, storage.ErrReceiverClosed) {
				return abortIfClosed(err)
			}
			return fmt.Errorf("frozen-mirror: %w", err)
		}
	}
	// Granular handoffs already prepared dependencies and installed their lots.
	// Keep regional consolidation off the global Knowledge carrier as well.
	finishCall := s.call
	if offer.Granular {
		finishCall = s.exchangePrepared
	}
	if _, err = finishCall(ctx, request.Target.Host, Request{Kind: "stage", Transfer: &offer}); err != nil {
		if errors.Is(err, storage.ErrReceiverClosed) {
			return abortIfClosed(err)
		}
		return fmt.Errorf("stage: %w", err)
	}
	certificate, err := s.Store.EmitCausal(request.Operation)
	if err != nil {
		return fmt.Errorf("emit: %w", err)
	}
	if _, err = finishCall(ctx, request.Target.Host, Request{Kind: "install", Certificate: &certificate}); err != nil {
		return fmt.Errorf("install: %w", err)
	}
	if err := s.Store.CompleteCausal(request.Operation); err != nil {
		return err
	}
	if offer.Granular && !request.Subdivide {
		// Preserve the topology/summary convergence barrier, but only AFTER
		// every installation and durable completion. Writes no longer wait on
		// this exchange through either a cutover barrier or a region fence.
		_, err = s.call(ctx, request.Target.Host, Request{Kind: "exchange"})
		return err
	}
	return nil
}

// A target for current inventory, not a cap on writes born during copy.
const handoffGrainZones = 512

const maxChildRebuilds = 32

func (s *Service) hasNewPendingZone(operation string, planned map[tree.Key]struct{}) (bool, error) {
	zones, err := s.Store.TransferZones(operation)
	if err != nil {
		return false, err
	}
	for _, st := range zones {
		if !st.Transferred {
			if _, seen := planned[st.Zone.Key()]; !seen {
				return true, nil
			}
		}
	}
	return false, nil
}

func (s *Service) transferZones(ctx context.Context, operation string, known map[string]uint64) (moved int, err error) {
	progress := newTransferProgress(operation)
	defer func() {
		moved = progress.zones
		progress.log(err)
	}()
	shared := &flipKnown{known: known}
	sizer := newAdaptiveUnit(s.FlipUnitZones)
	rebuilds := 0
	for pass := 0; ; {
		mark := time.Now()
		state, err := s.Store.CausalState()
		progress.add("state", mark, 0)
		if err != nil {
			return 0, err
		}
		transfer, ok := state.Transfers[operation]
		if !ok {
			return 0, storage.ErrNotReady
		}
		zones, err := s.Store.TransferZones(operation)
		if err != nil {
			return 0, err
		}
		var pending []tree.ZoneKey
		var frozen map[tree.Key]bool
		planned := make(map[tree.Key]struct{}, len(zones))
		for _, st := range zones {
			if st.Transferred {
				continue
			}
			pending = append(pending, st.Zone)
			k := st.Zone.Key()
			planned[k] = struct{}{}
			if st.Frozen {
				if frozen == nil {
					frozen = map[tree.Key]bool{}
				}
				frozen[k] = true
			}
		}
		if len(pending) == 0 {
			return 0, nil
		}
		size := s.FlipUnitZones
		if size < 1 {
			size = flipUnitZones
		}
		heat := s.Heat
		if len(frozen) > 0 {
			base := heat
			heat = func(k tree.Key) int64 {
				v := int64(0)
				if base != nil {
					v = base(k)
				}
				if frozen[k] {
					return 1<<48 + v
				}
				return v
			}
		}
		rebuilt := false
		for _, units := range flipUnits(pending, heat, size) {
			err := s.flipLevel(ctx, transfer, units, shared, progress, sizer)
			if err == nil {
				continue
			}
			if !transfer.Frozen && ctx.Err() == nil && errors.Is(err, storage.ErrNotReady) && rebuilds < maxChildRebuilds {
				// A child born during a parent's copy joins the MigrationSet in
				// its write transaction. Rebuild only if a genuinely new zone
				// appeared, without advancing pass or spinning on other errors.
				if added, checkErr := s.hasNewPendingZone(operation, planned); checkErr == nil && added {
					rebuilds++
					rebuilt = true
					break
				}
			}
			return 0, err
		}
		if rebuilt {
			continue
		}
		// Two pre-freeze passes: existing zones, then zones born meanwhile.
		// Under sustained zone creation FreezeRegion closes the door, and the
		// post-freeze call drains every remaining straggler.
		pass++
		if !transfer.Frozen && pass >= 2 {
			return 0, nil
		}
	}
}

// transferProgress times the steps of one zone transfer and logs them every
// 5 s and at the end: a rare event per transfer, never per write. A step whose
// cost grows with the zones already moved shows here first (REM-87).
type transferProgress struct {
	mu        sync.Mutex
	operation string
	started   time.Time
	logged    time.Time
	zones     int
	batches   int
	steps     map[string]time.Duration
	slowest   map[string]time.Duration
	// hold is the longest time one lot had no writer, from FreezeZones to
	// install-zone: what a write to a moving zone waits at worst.
	hold time.Duration
}

func (p *transferProgress) held(d time.Duration) {
	p.mu.Lock()
	p.hold = max(p.hold, d)
	p.mu.Unlock()
}

func newTransferProgress(operation string) *transferProgress {
	now := time.Now()
	return &transferProgress{operation: operation, started: now, logged: now, steps: map[string]time.Duration{}, slowest: map[string]time.Duration{}}
}

// add charges the time since mark to step, counts zones once installed, and
// returns the new mark.
func (p *transferProgress) add(step string, mark time.Time, zones int) time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	took := now.Sub(mark)
	p.steps[step] += took
	p.slowest[step] = max(p.slowest[step], took)
	if zones > 0 {
		p.zones += zones
		p.batches++
	}
	if now.Sub(p.logged) >= 5*time.Second {
		p.logLocked(nil)
	}
	return now
}

func (p *transferProgress) log(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.logLocked(err)
}

func (p *transferProgress) logLocked(err error) {
	p.logged = time.Now()
	args := []any{"operation", p.operation, "zones", p.zones, "units", p.batches, "elapsed", time.Since(p.started).Round(time.Millisecond), "hold_max", p.hold.Round(time.Millisecond)}
	for _, step := range []string{"state", "freeze", "mirror", "stage", "emit", "install"} {
		args = append(args, step, p.steps[step].Round(time.Millisecond), step+"_max", p.slowest[step].Round(time.Millisecond))
	}
	if err != nil {
		args = append(args, "err", err)
	}
	slog.Info("zone transfer progress", args...)
}

// wireTransfer is what a transfer request carries: the certificate (and the
// snapshots the caller sets), not the per-zone states. Receivers read only
// those; the states map, one entry per zone of the operation, was resent with
// every preload and stage-zone call: ≈6 GB per split on AWS (REM-87).
func wireTransfer(t storage.CausalTransfer) storage.CausalTransfer {
	t.Snapshots = nil
	return t
}

func (s *Service) Reserve(plan protocol.TopologyPlan) error {
	state, err := s.Store.CausalState()
	if err != nil {
		return err
	}
	replica, err := state.Replica()
	if err != nil {
		return err
	}
	// An intent records the decision (vnodes to add, base view), not the
	// planner's per-zone forecast: validation recomputes changes from the view
	// and ignores these, and only the author reads intents. A split listed
	// every moving zone here, 12 MB gossiped to every node (REM-121).
	plan.Changes = nil
	intent := causal.JoinIntent{Author: s.Self, Dependencies: replica.Frontier(), Plan: plan}
	return s.Store.MergeCausal(causal.TopologyDelta{Intents: []causal.JoinIntent{intent}})
}
func (s *Service) PendingSpawnNames() ([]string, error) {
	state, err := s.Store.CausalState()
	if err != nil {
		return nil, err
	}
	replica, err := state.Replica()
	if err != nil {
		return nil, err
	}
	view := replica.Current()
	for _, intent := range replica.DeltaSince(nil).Intents {
		if intent.Author.VNode != s.Self.VNode {
			continue
		}
		var names []string
		for _, vnode := range intent.Plan.Add {
			if !view.HasName(vnode.Name) && !landedNear(view, s.VNode.ID, vnode.ID) {
				names = append(names, vnode.Name)
			}
		}
		if len(names) > 0 {
			return names, nil
		}
	}
	return nil, nil
}

// landedNear reports that a planned vnode has joined under another name: a
// spawned vnode takes a fresh name keeping the target's first 64 bits
// (SPAWN-1), so the planned name itself never appears. The planned ID forks
// the donor at bit b; an active vnode other than the donor that shares the
// target's first min(64, b+1) bits is that join. Without this, the donor kept
// asking for the same target forever (2026-11-19).
func landedNear(view *tree.View, donor, target tree.ID) bool {
	need := min(64, int(tree.CommonPrefixLen(donor, target))+1)
	for _, v := range view.Active {
		if v.ID != donor && int(tree.CommonPrefixLen(v.ID, target)) >= need {
			return true
		}
	}
	return false
}

// A shadow receiver must drive a dropped install itself: its donor may not yet
// have a maintenance worker (for example, several sequential startup joins).
func (s *Service) resumeIncoming(ctx context.Context) error {
	state, err := s.Store.CausalState()
	if err != nil {
		return err
	}
	var failures []error
	for id, transfer := range state.Transfers {
		c := transfer.Certificate
		if transfer.Installed || c.From == s.Self || len(c.Outputs) == 0 || c.Outputs[0].Holder != s.Self {
			continue
		}
		if _, err := s.call(ctx, c.From.Host, Request{Kind: "handoff", Operation: id, Token: c.Previous, Target: s.Self, TargetVNode: s.VNode, Region: c.Outputs[0].Region}); err != nil {
			failures = append(failures, fmt.Errorf("resume incoming %s: %w", id, err))
		}
	}
	return errors.Join(failures...)
}
