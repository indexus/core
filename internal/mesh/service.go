// Package mesh exchanges local rights and bytes without a metadata quorum.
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

const (
	KindMembership        = "membership"
	KindRights            = "rights"
	KindSummaryContribute = "summary-contribute"
	KindSummaryGet        = "summary-get"
	mirrorBatchZones      = 512
	freezeBacklogFloor    = 256
	freezeBacklogDivisor  = 2
	handoffGrainZones     = 512
	maxChildRebuilds      = 32
)

type Request struct {
	// Iterative means the caller conducts fallback discovery. Targets still
	// follow durable routing hints but do not recursively scan membership.
	Iterative bool `json:",omitempty"`

	Directory          []storage.RegionReferral `json:",omitempty"`
	Locations          []string                 `json:",omitempty"`
	Cold               *ColdProposal            `json:",omitempty"`
	Retirement         *causal.Member           `json:",omitempty"`
	Kind               string
	Membership         *MembershipPacket             `json:",omitempty"`
	RoutingDigest      causal.Digest                 `json:",omitzero"`
	Page               *storage.InventoryPageRequest `json:",omitempty"`
	Zone               tree.ZoneKey                  `json:",omitzero"`
	Region             tree.Region                   `json:",omitzero"`
	Input              causal.Digest                 `json:",omitzero"`
	Target, Owner      causal.Endpoint               `json:",omitzero"`
	TargetVNode        tree.VNodeDescriptor          `json:",omitzero"`
	Operation          causal.TransferID             `json:",omitzero"`
	Transfer           *storage.CausalTransfer       `json:",omitempty"`
	Cession            *causal.Cession               `json:",omitempty"`
	ZoneTransfers      []causal.ZoneTransfer         `json:",omitempty"`
	Seals              []storage.ZoneSeal            `json:",omitempty"`
	Mutations          []storage.Mutation            `json:",omitempty"`
	Batch              []storage.ZoneMutations       `json:",omitempty"`
	Record             *storage.Record               `json:",omitempty"`
	RequestID          string                        `json:",omitempty"`
	Visited            []causal.Owner                `json:",omitempty"`
	Hops               int                           `json:",omitempty"` // observation only, not a protocol limit
	Subdivide, Spawned bool                          `json:",omitempty"`
	// grainKiB is what the grain of this handoff holds; local, never sent.
	grainKiB             int
	Contributions        []Contribution          `json:",omitempty"`
	SummaryPage          *SummaryPage            `json:",omitempty"`
	Zones                []tree.ZoneKey          `json:",omitempty"`
	FallbackEntries      []storage.FallbackEntry `json:",omitempty"`
	RecordID, Collection string                  `json:",omitempty"`
	Description          []byte                  `json:",omitempty"`
	Descriptions         [][]byte                `json:",omitempty"`
	Host                 string                  `json:"-"`
}

type Contribution struct {
	// Incomplete invalidates a formerly complete subtree; never fold its value.
	Incomplete bool `json:",omitempty"`
	Epoch      uint64
	Holder     causal.Endpoint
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

// SummaryStatus versions cache completeness in the sender's persistent summary
// incarnation and volatile message stream, never in a membership/global epoch.
type SummaryStatus struct {
	Holder      causal.Endpoint
	Epoch       uint64
	Revision    uint64
	Unavailable bool
}

type Response struct {
	SummaryStatus  *SummaryStatus           `json:",omitempty"`
	Directory      []storage.RegionReferral `json:",omitempty"`
	Endpoint       causal.Endpoint          `json:",omitzero"`
	ColdPin        *storage.ColdPin         `json:",omitempty"`
	ColdDirty      bool                     `json:",omitempty"`
	Membership     *MembershipReply         `json:",omitempty"`
	RoutingDigest  causal.Digest            `json:",omitzero"`
	Page           *storage.InventoryPage   `json:",omitempty"`
	Rights         []causal.Right           `json:",omitempty"`
	Progress       map[string]uint64        `json:",omitempty"`
	Cession        *causal.Cession          `json:",omitempty"`
	Mutation       storage.Mutation         `json:",omitzero"`
	AppliedRegion  *tree.Region             `json:",omitempty"`
	AppliedBy      causal.Endpoint          `json:",omitzero"`
	Applied        bool                     `json:",omitempty"`
	AppliedCount   int                      `json:",omitempty"`
	FallbackEntry  *storage.FallbackEntry   `json:",omitempty"`
	Record         *storage.Record          `json:",omitempty"`
	Degraded       bool                     `json:",omitempty"`
	Inventory      []storage.Snapshot       `json:",omitempty"`
	Contributions  []Contribution           `json:",omitempty"`
	SummaryMore    bool                     `json:",omitempty"`
	Previous       *storage.Record          `json:",omitempty"`
	AppliedLocally bool                     `json:"-"`
	Durability     string                   `json:",omitempty"`
	Description    []byte                   `json:",omitempty"`
}
type Transport interface {
	Exchange(context.Context, string, Request) (Response, error)
}
type Service struct {
	controlMu     sync.Mutex
	controlClosed bool
	membership    *membershipWire
	Store         *storage.Store
	Self          causal.Endpoint
	VNode         tree.VNodeDescriptor
	Peers         Transport
	// Activated, when set, runs right after this vnode publishes its own
	// activation. A join keeps acquiring regions after that point, so a node
	// caching a routing view refreshes it here rather than when Join returns.
	Activated func()
	// Prevent overlapping retries of this receiver's join, without serializing
	// other machines or independent donor authority tokens.
	join sync.Mutex
	move sync.Mutex
	// Join and concurrent install-zone handlers can both publish this disk's
	// first activation. Publish that local membership announcement once.
	activationMu sync.Mutex
	// One successor per token; independent certified regions share only the
	// store's short transactional writer lock, not a network-length mutex.
	handoffRights rightGates
	// grain sizes the next handoff grain, in KiB, from how long the last
	// regional freezes lasted (GRAIN-1). Nil until the first grain.
	grainOnce sync.Once
	grain     *adaptiveUnit
	coldMu    sync.Mutex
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
	// regions are the regional hints of ROUTE-REGION-1, under routeMu.
	regions regionRoutes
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
	// flipUnitHoldGoal (4..2048 zones, starting at 16) with 1 unit in flight.
	FlipUnitZones, FlipUnitsInFlight int
	// Spawned marks this node's own join requests (see Request.Spawned).
	Spawned bool
	// ReplicaMachine names a holder's machine for R(z); nil uses the host's
	// address without its port (machineOf).
	ReplicaMachine func(causal.Endpoint) string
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
	cutoverMu      sync.Mutex
	cutovers       map[tree.Key]chan struct{}
	regionCutovers map[causal.TransferID]regionCutover
	// installedMu tracks recently installed zones until their first local
	// write ACK (metrics.Handoffs.InstallToFirstWrite). installedCount keeps
	// steady-state writes lock-free when no zones are pending observation.
	installedCount atomic.Int64
	installedMu    sync.Mutex
	installedAt    map[tree.Key]time.Time
}

// Close cancels workers before the durable store is closed. Fences survive it.
func (s *Service) Close() {
	s.jobs.close()
	s.controlMu.Lock()
	s.controlClosed = true
	w := s.membership
	s.controlMu.Unlock()
	if w != nil {
		w.close()
	}
}
func (s *Service) membershipTransport() *membershipWire {
	s.controlMu.Lock()
	defer s.controlMu.Unlock()
	if s.membership == nil {
		s.membership = newMembershipWire(func() (*MembershipEnvelope, error) {
			root, genesis, delta, err := s.Store.Membership()
			if err != nil {
				return nil, err
			}
			return &MembershipEnvelope{Root: root, Genesis: genesis, Delta: delta}, nil
		}, func(e MembershipEnvelope) error {
			root, genesis, _, err := s.Store.Membership()
			if err != nil {
				return err
			}
			if e.Root != root || e.Genesis != genesis {
				return storage.ErrWrongCluster
			}
			return s.Store.MergeMembership(e.Delta)
		})
		if s.controlClosed {
			s.membership.close()
		}
	}
	return s.membership
}
func (s *Service) Membership() (*causal.Membership, error) {
	root, genesis, delta, err := s.Store.Membership()
	if err != nil {
		return nil, err
	}
	m, err := causal.NewMembership(root, genesis)
	if err != nil {
		return nil, err
	}
	err = m.Merge(delta)
	return m, err
}
func (s *Service) membershipSend(ctx context.Context, host string, p MembershipPacket) (MembershipReply, error) {
	out, err := s.call(ctx, host, Request{Kind: KindMembership, Membership: &p, Owner: s.Self})
	if err != nil {
		return MembershipReply{}, err
	}
	if out.Membership == nil {
		return MembershipReply{}, causal.ErrDependency
	}
	return *out.Membership, nil
}
func (s *Service) call(ctx context.Context, host string, r Request) (Response, error) {
	if err := ctx.Err(); err != nil {
		return Response{}, err
	}
	if s.Peers == nil {
		return Response{}, storage.ErrNotReady
	}
	out, err := s.Peers.Exchange(ctx, host, r)
	out.AppliedLocally = false
	return out, err
}

// endpointCall follows address updates of the same durable disk. A different
// owner cannot answer another disk's ticket namespace; only an explicit drain
// receipt can make its old issued transfer obsolete.
func (s *Service) endpointCall(ctx context.Context, to causal.Endpoint, r Request) (Response, error) {
	routing, err := s.Store.CausalRouting()
	if err != nil {
		return Response{}, err
	}
	if resolved, e := routing.Resolve(to); e == nil && resolved.Owner == to.Owner {
		to = resolved
	}
	return s.call(ctx, to.Host, r)
}
func (s *Service) finishCancellation(ctx context.Context, c causal.Cession) error {
	routing, err := s.Store.CausalRouting()
	if err != nil {
		return err
	}
	if c.Ticket != 0 && !routing.ReceiverDrained(c.Target) {
		if _, err = s.endpointCall(ctx, c.Target, Request{Kind: "cancel", Cession: &c}); err != nil {
			return err
		}
	}
	return s.Store.FinishAbortCausal(c.ID)
}
func (s *Service) Exchange(ctx context.Context, host string, r Request) (Response, error) {
	return s.call(ctx, host, r)
}
func (s *Service) Write(ctx context.Context, id string, record storage.Record) (Response, error) {
	return s.Handle(ctx, Request{Kind: "write", RequestID: id, Record: &record})
}

// Handle serves one mesh request. It is a table: one line per kind, the work
// in the handler it names. A handler that needs a field refuses the request
// without it (causal.ErrConflict).
func (s *Service) Handle(ctx context.Context, r Request) (out Response, err error) {
	if err = ctx.Err(); err != nil {
		return out, err
	}
	if r.Kind != KindMembership && r.Membership != nil {
		return out, causal.ErrConflict
	}
	switch r.Kind {
	// membership and routing
	case KindMembership:
		return s.handleMembership(ctx, r)
	case "directory":
		return out, s.Store.MergeDirectory(r.Directory)
	case KindRights:
		return s.handleRights(r)
	case "move-host":
		return out, s.MoveTo(ctx, r.Target)

	// data
	case "write":
		return s.handleWrite(ctx, r)
	case KindInventoryPrefix, "inventory":
		return s.handleInventory(ctx, r)
	case KindSummaryContribute, KindSummaryGet:
		return s.handleSummaryRouting(r)
	case KindAdmitCollection, KindGetCollection:
		return s.handleCollection(r, out)

	// transfer, in protocol order
	case "handoff":
		return s.handleHandoff(ctx, r)
	case "admit":
		return s.handleAdmit(r)
	case "cancel":
		if r.Cession == nil {
			return out, causal.ErrConflict
		}
		return out, s.Store.CancelCausal(*r.Cession)
	case "preload":
		if r.Transfer == nil {
			return out, causal.ErrConflict
		}
		out.Progress, err = s.Store.PreloadCausal(*r.Transfer)
		return out, err
	case "mirror":
		if len(r.Batch) > 0 {
			return out, s.Store.MirrorBatch(r.Operation.String(), r.Batch)
		}
		return out, s.Store.Mirror(r.Operation.String(), r.Zone, r.Mutations)
	case "stage":
		if r.Transfer == nil {
			return out, causal.ErrConflict
		}
		return out, s.Store.StageCausal(*r.Transfer)
	case "stage-zone":
		return out, s.handleStageZones(r)
	case "install":
		return out, s.handleInstall(r)
	case "install-zone":
		return out, s.handleInstallZones(r)

	// cold storage, shadows, fallback
	case KindColdPin, KindColdCheck, KindColdRelease, KindColdWitness:
		return s.handleCold(r)
	case KindShadowSeqs, KindShadowPreload, KindShadowMirror:
		return s.handleShadow(r)
	case KindFallbackWrite, KindFallbackRepair, KindOwnerHeartbeat, KindDegradedRead:
		return s.handleFallback(r)
	default:
		return out, fmt.Errorf("unknown mesh operation %q", r.Kind)
	}
}

func (s *Service) handleMembership(ctx context.Context, r Request) (out Response, err error) {
	if r.Membership == nil {
		return out, causal.ErrConflict
	}
	reply, err := s.membershipTransport().receive(ctx, r.Owner.Host, *r.Membership)
	out.Membership = &reply
	return out, err
}

// handleRights answers with this disk's rights in a region, its endpoint and
// the part of its read directory that intersects the region.
func (s *Service) handleRights(r Request) (out Response, err error) {
	if out.Rights, err = s.Store.Rights(r.Region); err != nil {
		return out, err
	}
	if out.Endpoint, err = s.Store.Endpoint(s.Self.Host); err != nil {
		return out, err
	}
	refs, err := s.Store.ReadDirectory()
	if err != nil {
		return out, err
	}
	for _, ref := range refs {
		if part, ok := ref.Region.Intersect(r.Region); ok {
			ref.Region = part
			out.Directory = append(out.Directory, ref)
		}
	}
	return out, nil
}

// handleSummaryRouting is the mesh half of a summary request: it refuses a
// caller whose routing digest differs from this disk's.
func (s *Service) handleSummaryRouting(r Request) (out Response, err error) {
	routing, err := s.Store.CausalRouting()
	if err != nil {
		return out, err
	}
	out.RoutingDigest = routing.RoutingDigest()
	if r.RoutingDigest != (causal.Digest{}) && r.RoutingDigest != out.RoutingDigest {
		return out, causal.ErrDependency
	}
	return out, nil
}

func (s *Service) handleInventory(ctx context.Context, r Request) (out Response, err error) {
	if r.Page == nil || r.Target.Valid() && r.Target.Owner != s.Self.Owner {
		return out, causal.ErrConflict
	}
	var query *tree.ZoneKey
	if r.Kind == KindInventoryPrefix {
		query = &r.Zone
	}
	var page storage.InventoryPage
	if out.Inventory, page, err = s.Store.CausalInventoryPage(ctx, query, *r.Page); err == nil {
		out.Page = &page
	}
	return out, err
}

// handleHandoff starts or follows a handoff. A spawned join nobody wants any
// more is refused, unless it already started or its target is placed.
func (s *Service) handleHandoff(ctx context.Context, r Request) (out Response, err error) {
	if r.Spawned && s.Wanted != nil && !s.Wanted() && !r.Operation.Valid() {
		s.jobs.mu.Lock()
		started := s.jobs.jobs[handoffKey(r)] != nil
		s.jobs.mu.Unlock()
		routing, err := s.Store.CausalRouting()
		if err != nil {
			return out, err
		}
		current, err := routing.Placement(r.Target.VNode)
		active := err == nil && current.VNode == r.Target.VNode
		if !started && !active {
			return out, ErrNotNeeded
		}
	}
	return out, s.handoffAsync(ctx, r, handoffWait)
}

// handleAdmit reserves an incoming cession. For a physical move of this
// vnode, the existing logical contact is preserved before the admission is
// acknowledged: a constant-size fact that survives receipt GC and restart.
func (s *Service) handleAdmit(r Request) (out Response, err error) {
	if r.Cession == nil {
		return out, causal.ErrConflict
	}
	c, err := s.Store.ReserveCausal(*r.Cession)
	if err != nil {
		return out, err
	}
	if c.Source.VNode == c.Target.VNode && c.Target.Owner == s.Self.Owner {
		if err = s.Store.MergeMembership(causal.MembershipDelta{Members: []causal.Member{{VNode: s.VNode, Endpoint: c.Source}}}); err != nil {
			return out, err
		}
	}
	out.Cession = &c
	return out, nil
}

func (s *Service) handleStageZones(r Request) error {
	if len(r.Seals) > 0 {
		return s.Store.CertifyZones(r.Operation, r.Owner.VNode, r.Seals)
	}
	if r.Transfer == nil || len(r.Transfer.Snapshots) == 0 {
		return causal.ErrConflict
	}
	return s.Store.StageZones(r.Operation, r.Transfer.Cession.Source.VNode, r.Transfer.Snapshots)
}

// physicalMove is a transfer between two disks of the same vnode: it changes
// no placement, so no activation is published for it.
func physicalMove(from, to causal.Endpoint) bool {
	return from.VNode == to.VNode && from.Owner != to.Owner
}

func (s *Service) handleInstall(r Request) error {
	if r.Cession == nil {
		return causal.ErrConflict
	}
	if err := s.Store.InstallCausal(*r.Cession); err != nil {
		return err
	}
	metrics.Handoffs.Taken.Add(1)
	if physicalMove(r.Cession.Source, r.Cession.Target) {
		return nil
	}
	return s.publishActivation()
}

// handleInstallZones certifies the final delta and mounts the lot in one
// durable commit, in whichever form the source sent it.
func (s *Service) handleInstallZones(r Request) (err error) {
	if len(r.ZoneTransfers) == 0 {
		return causal.ErrConflict
	}
	switch {
	case len(r.Seals) > 0:
		err = s.Store.MountZones(r.Operation, r.Owner.VNode, r.Batch, r.Seals, nil, r.ZoneTransfers)
	case r.Transfer != nil && len(r.Transfer.Snapshots) > 0:
		err = s.Store.MountZones(r.Operation, r.Transfer.Cession.Source.VNode, nil, nil, r.Transfer.Snapshots, r.ZoneTransfers)
	default:
		err = s.Store.InstallZones(r.Operation, r.ZoneTransfers)
	}
	if err != nil {
		return err
	}
	s.noteZonesInstalled(r.ZoneTransfers, time.Now())
	if physicalMove(r.ZoneTransfers[0].From, r.ZoneTransfers[0].To) {
		return nil
	}
	return s.publishActivation()
}

func (s *Service) Sync(ctx context.Context, hosts []string) error {
	var failures []error
	for _, host := range hosts {
		if host != s.Self.Host {
			if err := s.membershipTransport().exchange(ctx, host, s.membershipSend); err != nil {
				failures = append(failures, err)
			}
		}
	}
	return errors.Join(failures...)
}
func (s *Service) publishActivation() error {
	s.activationMu.Lock()
	defer s.activationMu.Unlock()
	routing, err := s.Store.CausalRouting()
	if err != nil {
		return err
	}
	if current, e := routing.Placement(s.VNode.Name); e == nil {
		if current.VNode == s.VNode.Name {
			return nil
		} // physical MOVE publishes only at its end
		return storage.ErrNotOwner // irreversible retired logical identity
	}
	// A physical receiver may not yet know its logical member. Same-vnode
	// incoming authority still cannot publish a physical endpoint through ACT-1.
	state, e := s.Store.CausalState()
	if e != nil {
		return e
	}
	for _, tr := range state.Transfers {
		c := tr.Cession
		if c.Target.Owner == s.Self.Owner && c.Source.VNode == c.Target.VNode && c.Source.Owner != c.Target.Owner {
			return nil
		}
	}
	if _, err = s.Store.PublishActivation(s.VNode, s.Self); err != nil {
		if errors.Is(err, storage.ErrNotReady) {
			return nil
		} // no installed first piece yet
		return err
	}
	if s.Activated != nil {
		s.Activated()
	}
	return nil
}
func (s *Service) Query(ctx context.Context) ([]storage.Snapshot, error) {
	return s.query(ctx, Request{Kind: "inventory"})
}

func (s *Service) Join(ctx context.Context) error {
	s.join.Lock()
	defer s.join.Unlock()
	cold, err := s.Store.ColdStatus()
	if err != nil {
		return err
	}
	if cold.Drain != nil {
		return storage.ErrReceiverClosed
	}
	retry := 10 * time.Millisecond
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		// A failed regional install may consume the donor's last right, so
		// rights discovery alone cannot find that pending ticket afterwards.
		if err := s.resumeIncoming(ctx); err != nil {
			return err
		}
		m, err := s.Membership()
		if err != nil {
			return err
		}
		view := m.Current()
		active := view.HasName(s.VNode.Name)
		if !active {
			if err = view.Add(s.VNode.Name, s.VNode.ID); err != nil {
				return err
			}
		}
		desired, err := tree.Cell(view, s.VNode.Name)
		if err != nil {
			return err
		}
		rights, err := s.Store.Rights(desired)
		if err != nil {
			return err
		}
		var coverage []tree.Region
		for _, right := range rights {
			coverage = append(coverage, right.Region)
		}
		if tree.CoversRegions(desired, coverage) {
			return s.publishActivation()
		}
		progressed := false
		donors, e := s.discoverRights(ctx, m, desired, coverage)
		if e != nil {
			return e
		}
		attempted := map[causal.Owner]bool{}
		for _, donor := range donors {
			if attempted[donor.endpoint.Owner] {
				continue
			}
			attempted[donor.endpoint.Owner] = true
			right := donor.right
			part, ok := right.Region.Intersect(desired)
			if !ok || tree.CoversRegions(part, coverage) {
				continue
			}
			req := Request{Kind: "handoff", Input: right.ID, Region: part, Target: s.Self, TargetVNode: s.VNode, Subdivide: true, Spawned: s.Spawned && !active}
			_, e = s.joinCall(ctx, donor.endpoint, req)
			if e != nil && !errors.Is(e, ErrHandoffPending) && !errors.Is(e, storage.ErrConflict) && !errors.Is(e, storage.ErrNotOwner) && !errors.Is(e, storage.ErrNotReady) && !errors.Is(e, causal.ErrDependency) && !errors.Is(e, causal.ErrConflict) {
				return e
			}
			progressed = progressed || e == nil
		}
		if progressed {
			retry = 10 * time.Millisecond
			if err = s.publishActivation(); err != nil {
				return err
			}
		} else {
			// Busy/stale proposals are not progress. Bound discovery and proposal
			// traffic while the donor finishes its existing durable decisions.
			retry = min(2*retry, 500*time.Millisecond)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retry):
		}
	}
}
func (s *Service) Rebalance(ctx context.Context) error {
	state, err := s.Store.CausalState()
	if err != nil {
		return err
	}
	if state.Moving != nil {
		return nil
	}
	cold, err := s.Store.ColdStatus()
	if err != nil {
		return err
	}
	if cold.Drain != nil {
		return nil
	}
	for _, tr := range state.Transfers {
		if tr.Cession.Target.Owner == s.Self.Owner && tr.Cession.Source.VNode == s.Self.VNode && tr.Phase != causal.TransferInstalled {
			return nil
		}
	}
	m, err := s.Membership()
	if err != nil {
		return err
	}
	endpoint, err := m.Endpoint(s.VNode.Name)
	if err != nil || endpoint.Owner != s.Self.Owner {
		return nil
	}
	return s.Join(ctx)
}

// Resume carries every durable decision of this disk one step further: an
// unwitnessed cold drain first, then each transfer by its phase, then the
// local housekeeping and the incoming transfers. Each part is independent:
// the failure of one never suppresses the others.
func (s *Service) Resume(ctx context.Context) error {
	cold, err := s.Store.ColdStatus()
	if err != nil {
		return err
	}
	if cold.Drain != nil && !cold.Drain.Witnessed {
		return s.ResumeCold(ctx)
	}
	state, err := s.Store.CausalState()
	if err != nil {
		return err
	}
	var failures []error
	for id, tr := range state.Transfers {
		failures = append(failures, s.resumeTransfer(ctx, id, tr))
	}
	failures = append(failures, s.resumeLocal(ctx, state)...)
	// An unavailable incoming source must never suppress an independent
	// outgoing durable decision, collection, or local frontier compaction.
	failures = append(failures, s.resumeIncoming(ctx))
	return errors.Join(failures...)
}

// resumeTransfer advances one transfer: a cancelled one is cancelled on both
// sides, an installed one is collected, any other is pursued by its source.
func (s *Service) resumeTransfer(ctx context.Context, id causal.TransferID, tr storage.CausalTransfer) error {
	c := tr.Cession
	source := c.Source.Owner == s.Self.Owner
	var err error
	switch {
	case tr.Phase == causal.TransferCancelled && c.Target.Owner == s.Self.Owner:
		return s.Store.CancelCausal(c)
	case tr.Phase == causal.TransferCancelled:
		err = s.finishCancellation(ctx, c)
	case tr.Phase == causal.TransferInstalled:
		err = s.Store.CollectTransferred(id)
	case !source:
		return nil
	default:
		return s.pursueTransfer(ctx, id, c)
	}
	if err == nil && source {
		metrics.HandoffEnded(id.String(), true)
	}
	return err
}

// pursueTransfer runs the handoff of a transfer this disk is the source of.
// A conflict on a transfer that no longer exists is not a failure.
func (s *Service) pursueTransfer(ctx context.Context, id causal.TransferID, c causal.Cession) error {
	err := s.handoff(ctx, Request{Kind: "handoff", Operation: id, Input: c.Input.ID, Target: c.Target, Region: c.Region})
	if !errors.Is(err, storage.ErrConflict) {
		return err
	}
	latest, readErr := s.Store.CausalState()
	if readErr != nil {
		return err
	}
	if _, exists := latest.Transfers[id]; !exists {
		return nil
	}
	return err
}

// resumeLocal is the housekeeping that needs no other disk: a host move in
// progress, otherwise merging local rights and compacting the read directory.
func (s *Service) resumeLocal(ctx context.Context, state storage.CausalState) (failures []error) {
	if state.Moving != nil {
		return []error{s.MoveTo(ctx, *state.Moving)}
	}
	for _, step := range []func() error{s.Store.CoalesceLocalRights, s.Store.CompactReadDirectory} {
		if err := step(); err != nil && !errors.Is(err, storage.ErrNotReady) {
			failures = append(failures, err)
		}
	}
	return failures
}

func (s *Service) resumeIncoming(ctx context.Context) error {
	state, err := s.Store.CausalState()
	if err != nil {
		return err
	}
	var failures []error
	for id, tr := range state.Transfers {
		c := tr.Cession
		if c.Target.Owner != s.Self.Owner || tr.Phase == causal.TransferInstalled || tr.Phase == causal.TransferCancelled {
			continue
		}
		_, e := s.joinCall(ctx, c.Source, Request{Kind: "handoff", Operation: id, Input: c.Input.ID, Target: c.Target, Region: c.Region})
		if e != nil && !errors.Is(e, ErrHandoffPending) {
			failures = append(failures, e)
		}
	}
	return errors.Join(failures...)
}
func (s *Service) MoveTo(ctx context.Context, target causal.Endpoint) error {
	s.move.Lock()
	defer s.move.Unlock()
	state, err := s.Store.CausalState()
	if err != nil {
		return err
	}
	if state.Moving != nil {
		target = *state.Moving
	} else {
		m, e := state.MembershipReplica()
		if e != nil {
			return e
		}
		current, e := m.Endpoint(s.VNode.Name)
		if e != nil {
			return e
		}
		if current.Owner == target.Owner {
			return nil
		}
		if current.Epoch == ^uint64(0) {
			return causal.ErrConflict
		}
		target.Epoch = current.Epoch + 1
		if err = s.Store.BeginCausalMove(target); err != nil {
			return err
		}
	}
	for {
		if err = ctx.Err(); err != nil {
			return err
		}
		rights, e := s.Store.Rights(tree.Region{})
		if e != nil {
			return e
		}
		if len(rights) == 0 {
			break
		}
		right := rights[0]
		err = s.handoff(ctx, Request{Kind: "handoff", Input: right.ID, Target: target, Region: right.Region, Subdivide: true})
		if errors.Is(err, storage.ErrConflict) || errors.Is(err, causal.ErrConflict) || errors.Is(err, storage.ErrNotOwner) {
			continue
		}
		if err != nil {
			return err
		}
	}
	directory, e := s.Store.ReadDirectory()
	if e != nil {
		return e
	}
	if _, err = s.call(ctx, target.Host, Request{Kind: "directory", Directory: directory}); err != nil {
		return err
	}
	if _, err = s.Store.PublishCausalMove(); err != nil {
		return err
	}
	return s.Sync(ctx, []string{target.Host})
}
func (s *Service) ReceiveMove(ctx context.Context, source string) error {
	_, err := s.call(ctx, source, Request{Kind: "move-host", Target: s.Self})
	return err
}
func (s *Service) Reserve(plan protocol.TopologyPlan) error { return s.Store.ReserveSpawns(plan.Add) }
func (s *Service) PendingSpawnNames() ([]string, error)     { return s.Store.PendingSpawnNames() }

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

type discoveredRight struct {
	right    causal.Right
	endpoint causal.Endpoint
}

func (s *Service) discoverRights(ctx context.Context, m *causal.Membership, region tree.Region, coverage []tree.Region) ([]discoveredRight, error) {
	// Inserting a vnode changes a local XOR cell. Probe those former neighbours
	// first, not the whole cluster. Successor exceptions bridge stale placement.
	before := m.Current()
	before.Remove(s.VNode.Name)
	var pending, others []causal.Endpoint
	state, err := s.Store.CausalState()
	if err != nil {
		return nil, err
	}
	for _, tr := range state.Transfers {
		if tr.Cession.Target.Owner == s.Self.Owner && tr.Phase != causal.TransferInstalled {
			pending = append(pending, tr.Cession.Source)
		}
	}
	for _, member := range m.Export().Members {
		if member.Retired || member.Endpoint.Owner == s.Self.Owner {
			continue
		}
		cell, e := tree.Cell(before, member.VNode.Name)
		if _, overlap := cell.Intersect(region); e == nil && overlap {
			pending = append(pending, member.Endpoint)
		} else {
			others = append(others, member.Endpoint)
		}
	}
	pending = append(pending, others...)
	seen := map[causal.Endpoint]bool{}
	var failures []error
	for len(pending) > 0 {
		to := pending[0]
		pending = pending[1:]
		if seen[to] || to.Owner == s.Self.Owner {
			continue
		}
		seen[to] = true
		remote, e := s.joinCall(ctx, to, Request{Kind: KindRights, Region: region})
		if e != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			failures = append(failures, e)
			continue
		}
		endpoint := remote.Endpoint
		if !endpoint.Valid() {
			endpoint = to
		}
		var useful []discoveredRight
		for _, right := range remote.Rights {
			if right.Owner != endpoint.Owner {
				return nil, causal.ErrConflict
			}
			part, overlap := right.Region.Intersect(region)
			if overlap && !tree.CoversRegions(part, coverage) {
				useful = append(useful, discoveredRight{right, endpoint})
			}
		}
		if len(useful) > 0 {
			return useful, nil
		}
		var refs []causal.Endpoint
		for _, ref := range remote.Directory {
			part, overlap := ref.Region.Intersect(region)
			if overlap && !tree.CoversRegions(part, coverage) {
				refs = append(refs, ref.Endpoint)
			}
		}
		pending = append(refs, pending...)
	}
	if len(failures) > 0 {
		return nil, errors.Join(failures...)
	}
	return nil, nil
}
