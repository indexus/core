package indexus

import (
	"context"
	"errors"
	"math"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

const (
	summaryRemoteWindow = time.Second
	summaryRetryAfter   = 3 * time.Second
	summaryRetryCap     = 30 * time.Second
	summaryRPCTimeout   = 2 * time.Second
	// A poll page holds at most this many boundaries (about 350 bytes each in
	// JSON, far below the transport's 32 MiB cap), within summaryPollTimeout.
	summaryPollPage    = 8192
	summaryPollTimeout = 10 * time.Second
	// Boundary reconcile must outpace handoff storms: a one-minute cadence
	// left root lag stranded for the whole drain after soft topology races.
	summaryBoundaryReconcileEvery = 5 * time.Second
	// A poll that changes nothing while no write and no contribution arrived
	// doubles the wait before the next one, up to this cap. Each poll exports
	// every boundary of the peer (87 000 on a 300 000-record node): at a 5 s
	// cadence that alone kept an idle node at 5 to 10 % of a core.
	summaryBoundaryReconcileIdleMax = 2 * time.Minute
	summaryInventoryEvery           = 5 * time.Minute
	summaryContributionHops         = 64
	summaryContributionBatch        = 512
	// summaryFullTicksAfterChange is how many consecutive Update ticks run the
	// boundary reconciliation after an authority change.
	summaryFullTicksAfterChange = 5
)

// summaryContribution is one child's absolute versioned total as retained by
// its parent. Replacing it is the only allowed update; a bare delta is not.
type summaryContribution struct {
	epoch      uint64
	holder     causal.Holder
	value      *Abelian
	revision   uint64
	generation uint64
	// exact is the one location of every record below the child, or "".
	exact string
}

var foldTrace = os.Getenv("INDEXUS_FOLD_TRACE") == "1"

var emptySummaryValue = NewAbelian(0, nil)

type summaryEdge struct {
	pending     *mesh.Contribution
	lastAttempt time.Time
	failures    int
	// retryAt holds a failed edge back until its backoff expires, so one
	// unreachable parent does not make every later flush resend it.
	retryAt time.Time
	// stale: the value is read from the store when the edge is sent.
	stale bool
}

func coalesceDecision(lastAttempt, now time.Time, window time.Duration) (sendNow bool, wait time.Duration) {
	if lastAttempt.IsZero() || !now.Before(lastAttempt.Add(window)) {
		return true, 0
	}
	return false, lastAttempt.Add(window).Sub(now)
}

func localContributionValue(value *Abelian) *Abelian {
	if value == nil {
		return emptySummaryValue
	}
	for _, correction := range value.compensation {
		if correction != 0 {
			return NewAbelian(value.count, value.Metrics())
		}
	}
	return value
}

func contributionFromWire(in mesh.Contribution) summaryContribution {
	return summaryContribution{
		epoch: in.Epoch, revision: in.Revision,
		generation: in.Generation,
		holder:     in.Holder,
		value:      NewAbelian(in.Count, append([]float64(nil), in.Metrics...)),
		exact:      exactBelow(in.Location, in.Exact),
	}
}

// exactBelow keeps a peer's exact location only if it lies below location.
func exactBelow(location, exact string) string {
	if !strings.HasPrefix(exact, summaryPath(location)) {
		return ""
	}
	return exact
}

func recordDelta(record storage.Record, previous *storage.Record) (add, remove *Abelian) {
	if previous != nil && !previous.Deleted {
		remove = NewAbelian(itemCount(previous.Weight), previous.Metrics)
	}
	if !record.Deleted {
		add = NewAbelian(itemCount(record.Weight), record.Metrics)
	}
	return add, remove
}

// itemCount is how many items a record of this weight counts for.
func itemCount(weight float64) int { return int(math.Round(storage.WeightOf(weight))) }

func (n *Node) meshOwnsHere(collection, location string) bool {
	cached := n.mesh.topology.Load()
	if cached == nil || !cached.local {
		return false
	}
	zone, err := NewZoneKey(collection, location)
	if err != nil {
		return false
	}
	owner, _ := cached.view.OwnerName(zone.ID)
	return owner == n.Name()
}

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

func (n *Node) meshSummaryReady() bool {
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	return !n.mesh.lastFold.IsZero()
}

func (n *Node) meshEnsureSummary() bool { return n.meshEnsureSummaryContext(context.Background()) }

func (n *Node) meshEnsureSummaryContext(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	if n.meshSummaryReady() {
		return true
	}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !n.mesh.refreshMu.TryLock() {
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
		}
	}
	defer n.mesh.refreshMu.Unlock()
	if n.meshSummaryReady() {
		return true
	}
	if _, err := n.meshFoldOnAuthorityChangeContext(ctx, true); err != nil {
		return false
	}
	return n.meshSummaryReady()
}

func (n *Node) meshChildHolderCurrent(collection, location string, holder causal.Holder) bool {
	zone, err := NewZoneKey(collection, location)
	if err != nil {
		return false
	}
	snapshot, err := n.mesh.service.Store.CausalRouting()
	if err != nil {
		return false
	}
	current, err := snapshot.Route(zone.ID)
	return err == nil && current == holder
}

// meshArmFlushLocked makes sure one flush runs at or before at. The node keeps
// a single timer for all its edges: a timer per edge made a fold of N
// boundaries start N flushes, each of which walked all N edges.
func (n *Node) meshArmFlushLocked(at time.Time) {
	m := n.mesh
	if m.flushTimer != nil && !m.flushAt.After(at) {
		return
	}
	if m.flushTimer != nil {
		m.flushTimer.Stop()
	}
	m.flushAt = at
	m.flushTimer = time.AfterFunc(time.Until(at), func() {
		m.summaryMu.Lock()
		m.flushTimer = nil
		m.flushAt = time.Time{}
		m.summaryMu.Unlock()
		n.meshSendEdge(Key{})
	})
}

// meshStopFlushLocked cancels the scheduled flush (tests, shutdown).
func (n *Node) meshStopFlushLocked() {
	if n.mesh.flushTimer != nil {
		n.mesh.flushTimer.Stop()
		n.mesh.flushTimer = nil
		n.mesh.flushAt = time.Time{}
	}
}

type pendingSummaryEdge struct {
	key          Key
	contribution mesh.Contribution
}

func (n *Node) meshSendEdge(_ Key) {
	if n.mesh == nil {
		return
	}
	n.mesh.pushMu.Lock()
	if n.mesh.pushing {
		n.mesh.pushAgain = true
		n.mesh.pushMu.Unlock()
		return
	}
	n.mesh.pushing = true
	n.mesh.pushMu.Unlock()

	for {
		n.meshFlushPendingEdges()
		n.mesh.pushMu.Lock()
		if !n.mesh.pushAgain {
			n.mesh.pushing = false
			n.mesh.pushMu.Unlock()
			return
		}
		n.mesh.pushAgain = false
		n.mesh.pushMu.Unlock()
	}
}

func (n *Node) meshFlushPendingEdges() {
	began := time.Now()
	defer func() {
		elapsed := time.Since(began).Milliseconds()
		n.mesh.stats.flushes.Add(1)
		n.mesh.stats.flushLastMS.Store(elapsed)
		for {
			seen := n.mesh.stats.flushMaxMS.Load()
			if elapsed <= seen || n.mesh.stats.flushMaxMS.CompareAndSwap(seen, elapsed) {
				break
			}
		}
	}()

	n.mesh.summaryMu.Lock()
	pending := make([]pendingSummaryEdge, 0, len(n.mesh.pendingEdges))
	now := time.Now()
	for key := range n.mesh.pendingEdges {
		edge := n.mesh.edges[key]
		if edge != nil && edge.stale && !edge.retryAt.After(now) {
			if wire, err := n.storeWireLocked(key); err == nil {
				edge.pending, edge.stale = &wire, false
			}
		}
		if edge == nil || edge.pending == nil {
			delete(n.mesh.pendingEdges, key)
			continue
		}
		if edge.retryAt.After(now) {
			continue // its own retry is armed
		}
		pending = append(pending, pendingSummaryEdge{key: key, contribution: *edge.pending})
		edge.lastAttempt = now
	}
	n.mesh.summaryMu.Unlock()
	if len(pending) == 0 {
		return
	}

	replica, err := n.meshReplica()
	failures := make(map[Key]error, len(pending))
	byHost := map[string][]pendingSummaryEdge{}
	for _, item := range pending {
		if err != nil {
			failures[item.key] = err
			continue
		}
		parent := BASE64.Parent(item.contribution.Location)
		holder, resolveErr := meshResolveHolder(replica, item.contribution.Collection, parent)
		if resolveErr != nil {
			failures[item.key] = resolveErr
			continue
		}
		if holder == n.mesh.service.Self {
			failures[item.key] = n.meshAcceptWire(item.contribution)
			continue
		}
		byHost[holder.Host] = append(byHost[holder.Host], item)
	}
	hosts := make([]string, 0, len(byHost))
	for host := range byHost {
		hosts = append(hosts, host)
	}
	sort.Strings(hosts)

	type hostOutcome struct {
		failures map[Key]error
	}
	outcomes := make([]hostOutcome, len(hosts))
	var wg sync.WaitGroup
	for i, host := range hosts {
		wg.Add(1)
		go func(i int, host string, items []pendingSummaryEdge) {
			defer wg.Done()
			local := make(map[Key]error, len(items))
			for start := 0; start < len(items); start += summaryContributionBatch {
				part := items[start:min(start+summaryContributionBatch, len(items))]
				contributions := make([]mesh.Contribution, len(part))
				for j := range part {
					contributions[j] = part[j].contribution
				}
				batchErr := n.meshPushContributions(host, contributions)
				n.mesh.stats.pushBatches.Add(1)
				// NotOwner means at least one edge targeted a parent that
				// already handed off; the sender must re-resolve. It is not a
				// transport failure.
				if batchErr != nil && !errors.Is(batchErr, storage.ErrNotOwner) {
					n.mesh.stats.pushFailures.Add(1)
				}
				for _, item := range part {
					local[item.key] = batchErr
				}
			}
			outcomes[i] = hostOutcome{failures: local}
		}(i, host, byHost[host])
	}
	wg.Wait()
	for _, outcome := range outcomes {
		for key, batchErr := range outcome.failures {
			failures[key] = batchErr
		}
	}

	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	for _, item := range pending {
		edge := n.mesh.edges[item.key]
		if edge == nil {
			continue
		}
		if failures[item.key] != nil {
			edge.failures++
			wait := summaryRetryAfter << min(edge.failures-1, 8)
			edge.retryAt = time.Now().Add(min(wait, summaryRetryCap))
			n.meshArmFlushLocked(edge.retryAt)
			continue
		}
		edge.failures = 0
		edge.retryAt = time.Time{}
		sent := item.contribution
		if edge.pending != nil && edge.pending.Epoch == sent.Epoch && edge.pending.Revision == sent.Revision && edge.pending.Generation == sent.Generation && edge.pending.Holder == sent.Holder {
			edge.pending = nil
			delete(n.mesh.pendingEdges, item.key)
			continue
		}
		if edge.pending != nil {
			_, wait := coalesceDecision(edge.lastAttempt, time.Now(), summaryRemoteWindow)
			if wait == 0 {
				wait = time.Millisecond
			}
			n.meshArmFlushLocked(time.Now().Add(wait))
		}
	}
}

func (n *Node) meshPushContribution(in mesh.Contribution) error {
	parent := BASE64.Parent(in.Location)
	replica, err := n.meshReplica()
	if err != nil {
		return err
	}
	holder, err := meshResolveHolder(replica, in.Collection, parent)
	if err != nil {
		return err
	}
	if holder == n.mesh.service.Self {
		// The parent moved here between the scheduling of this edge and its
		// send. The service's own Handle ignores summary kinds (they are the
		// node's business), so a self-addressed exchange would report success
		// while dropping the contribution; accept it as an arriving one.
		return n.meshAcceptWire(in)
	}
	return n.meshPushContributions(holder.Host, []mesh.Contribution{in})
}

func (n *Node) meshPushContributions(host string, contributions []mesh.Contribution) error {
	if len(contributions) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), summaryRPCTimeout)
	defer cancel()
	_, err := n.mesh.service.Exchange(ctx, host, mesh.Request{
		Kind:          mesh.KindSummaryContribute,
		Contributions: contributions,
	})
	return err
}

func (n *Node) meshReplica() (storage.RoutingSnapshot, error) {
	replica, err := n.mesh.service.Store.CausalRouting()
	return replica, err
}

func meshResolveHolder(replica storage.RoutingSnapshot, collection, location string) (causal.Holder, error) {
	zone, err := NewZoneKey(collection, location)
	if err != nil {
		return causal.Holder{}, err
	}
	return replica.Route(zone.ID)
}

// meshFlushPending sends every pending edge now. One flush sends them all:
// calling it once per pending key walked the whole edge set once per key.
func (n *Node) meshFlushPending() {
	n.mesh.summaryMu.Lock()
	pending := len(n.mesh.pendingEdges)
	n.mesh.summaryMu.Unlock()
	if pending > 0 {
		n.meshSendEdge(Key{})
	}
}

func (n *Node) meshAuthorityDigest() (causal.Digest, error) {
	snapshot, err := n.mesh.service.Store.CausalRouting()
	if err != nil {
		return causal.Digest{}, err
	}
	return snapshot.AuthorityDigest(), nil
}

func (n *Node) meshFoldOnAuthorityChange(force bool) (bool, error) {
	return n.meshFoldOnAuthorityChangeContext(context.Background(), force)
}

func (n *Node) meshFoldOnAuthorityChangeContext(ctx context.Context, force bool) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	// Activation, maintenance and first reads can all request a rebuild.
	// Serialize the whole snapshot/fold and recheck whether it is still due
	// after waiting, instead of retaining several inventories concurrently.
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !n.mesh.inventoryMu.TryLock() {
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-ticker.C:
		}
	}
	defer n.mesh.inventoryMu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	snapshot, err := n.mesh.service.Store.CausalRouting()
	if err != nil {
		return false, err
	}
	digest := snapshot.AuthorityDigest()
	// Capture before the inventory snapshot. A concurrent commit may cause
	// one extra later scan, but can never be acknowledged without being read.
	revision, err := n.mesh.service.Store.Revision()
	if err != nil {
		return false, err
	}
	n.mesh.summaryMu.Lock()
	due := force || digest != n.mesh.lastFoldDigest || n.mesh.lastFold.IsZero() || (revision != n.mesh.lastFoldRevision && time.Since(n.mesh.lastFold) >= summaryInventoryEvery && n.inventoryQuiet())
	if !due {
		n.mesh.summaryMu.Unlock()
		return false, nil
	}
	n.mesh.foldAttempt++
	attempt := n.mesh.foldAttempt
	n.mesh.summaryMu.Unlock()
	complete, err := n.meshFoldLocalInventoryContext(ctx, snapshot.Current())
	n.mesh.finishInventoryFold(attempt, digest, revision, complete && err == nil)
	if err != nil {
		return false, err
	}
	return true, nil
}

func (m *meshRuntime) finishInventoryFold(attempt uint64, digest causal.Digest, revision uint64, complete bool) {
	m.summaryMu.Lock()
	defer m.summaryMu.Unlock()
	if attempt != m.foldAttempt {
		return
	}
	if complete {
		m.lastFoldDigest = digest
		m.lastFoldRevision = revision
		m.lastFold = time.Now()
	} else {
		// A stale snapshot is unfinished work, retried on the next tick.
		m.lastFold = time.Time{}
	}
}

func (n *Node) meshUpdateSummariesContext(ctx context.Context) error {
	return n.meshReconcileSummariesContext(ctx, false)
}

func (n *Node) meshReconcileSummariesContext(ctx context.Context, force bool) error {
	defer func() {
		if ctx.Err() == nil {
			n.meshScheduleCompaction()
		}
	}()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !n.mesh.refreshMu.TryLock() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
	defer n.mesh.refreshMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}

	if err := n.meshRefreshViewIfChanged(); err != nil {
		return err
	}
	digest, err := n.meshAuthorityDigest()
	if err != nil {
		return err
	}
	n.mesh.summaryMu.Lock()
	if digest != n.mesh.lastDigest {
		n.mesh.fullTicks = summaryFullTicksAfterChange
	}
	if n.mesh.fullTicks > 0 || n.meshSummaryActiveLocked() {
		n.mesh.pollEvery = summaryBoundaryReconcileEvery
	}
	every := max(n.mesh.pollEvery, summaryBoundaryReconcileEvery)
	full := force || n.mesh.summaries == nil || n.mesh.fullTicks > 0 || n.mesh.lastReconcile.IsZero() || time.Since(n.mesh.lastReconcile) >= every
	if n.mesh.fullTicks > 0 {
		n.mesh.fullTicks--
	}
	changedBefore := n.mesh.stats.pollChanged.Load()
	n.mesh.summaryMu.Unlock()

	if _, err := n.meshFoldOnAuthorityChangeContext(ctx, false); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n.meshFlushPending()
	var failed error
	if full {
		if err := n.meshPollRemoteHosts(); err != nil {
			failed = errors.Join(failed, err)
		} else {
			n.mesh.summaryMu.Lock()
			n.mesh.lastDigest = digest
			n.mesh.lastReconcile = time.Now()
			if n.mesh.stats.pollChanged.Load() != changedBefore {
				n.mesh.pollEvery = summaryBoundaryReconcileEvery
			} else {
				n.mesh.pollEvery = min(2*every, summaryBoundaryReconcileIdleMax)
			}
			n.meshMarkSummaryQuietLocked()
			n.mesh.summaryMu.Unlock()
		}
	}
	return failed
}

// meshSummaryActiveLocked reports a write, an accepted contribution or a
// failed push since the last poll: then the next poll keeps the short cadence.
func (n *Node) meshSummaryActiveLocked() bool {
	m := n.mesh
	return m.lastWrite.Load() > m.quietSince.write || m.stats.accepted.Load() != m.quietSince.accepted || m.stats.pushFailures.Load() != m.quietSince.pushFailures
}

func (n *Node) meshMarkSummaryQuietLocked() {
	m := n.mesh
	m.quietSince.write = m.lastWrite.Load()
	m.quietSince.accepted = m.stats.accepted.Load()
	m.quietSince.pushFailures = m.stats.pushFailures.Load()
}

func (n *Node) meshPollRemoteHosts() error {
	hosts, err := n.meshRemoteHosts()
	if err != nil {
		return err
	}
	var failed error
	for _, host := range hosts {
		failed = errors.Join(failed, n.meshPollHost(host))
	}
	return failed
}

// meshPollHost reads every boundary the host holds below this node's parents,
// one page at a time, and accepts each page as it arrives.
func (n *Node) meshPollHost(host string) error {
	page := &mesh.SummaryPage{Limit: summaryPollPage}
	for {
		ctx, cancel := context.WithTimeout(context.Background(), summaryPollTimeout)
		response, err := n.mesh.service.Exchange(ctx, host, mesh.Request{Kind: mesh.KindSummaryGet, TargetVNode: n.mesh.service.VNode, SummaryPage: page})
		cancel()
		n.mesh.stats.pollCalls.Add(1)
		if err != nil {
			n.mesh.stats.pollFailures.Add(1)
			return err
		}
		n.meshAcceptAll(response.Contributions)
		last := len(response.Contributions) - 1
		if !response.SummaryMore || last < 0 {
			return nil
		}
		page = &mesh.SummaryPage{Collection: response.Contributions[last].Collection, Location: response.Contributions[last].Location, Limit: summaryPollPage}
	}
}

func (n *Node) meshAcceptAll(contributions []mesh.Contribution) {
	dirty := map[Key]struct{}{}
	for _, contribution := range contributions {
		changed, parent, err := n.meshAcceptChild(contribution)
		if err != nil {
			continue
		}
		if changed {
			n.mesh.stats.pollChanged.Add(1)
			dirty[Key{Collection: contribution.Collection, Location: parent}] = struct{}{}
		}
	}
	for parent := range dirty {
		n.meshRefreshZone(parent.Collection, parent.Location)
	}
}

func (n *Node) meshRemoteHosts() ([]string, error) {
	snapshot, err := n.mesh.service.Store.CausalRouting()
	if err != nil {
		return nil, err
	}
	grants, err := snapshot.Grants(tree.Region{})
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var hosts []string
	for _, grant := range grants {
		if grant.Holder.Host == "" || grant.Holder.Host == n.mesh.service.Self.Host || seen[grant.Holder.Host] {
			continue
		}
		seen[grant.Holder.Host] = true
		hosts = append(hosts, grant.Holder.Host)
	}
	sort.Strings(hosts)
	return hosts, nil
}
