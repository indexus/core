package benchmark

import (
	"context"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/indexus/go-indexus-core/internal/protocol"
)

// SpawnEvent records one vnode added by the scaling policy.
//
// A spawn ends when the joiner is active (ACT-1: its first region installed,
// writers route to it, the rest of its cell is forwarded to the donor). The
// joiner then keeps acquiring its cell in the background exactly as a
// production node does through Join and the maintenance Rebalance; the
// scaler never waits for that, so one slow acquisition cannot stop other
// donors from splitting. This mirrors the protocol: activation is the event,
// coverage is incremental.
type SpawnEvent struct {
	Seconds    float64
	Machine    int
	Name       string
	Donor      string
	DonorRows  int
	DonateRows int
	KeepRows   int
	ForkBit    int
	GuardBit   int
	OwnedZones int
	// Split-search diagnostics explain why a vnode above the trigger may have
	// no canonical donor-only candidate.
	ExaminedBits int
	NonEmptyBits int
	BalancedBits int
	// StolenRows counts rows that left a vnode other than the donor between the
	// observation before the spawn and the first observation after it, excluding
	// known concurrent donors. This non-atomic diagnostic is not a HOT-1 proof.
	// DonorLostRows is what the donor actually shed.
	StolenRows    int
	DonorLostRows int
	// JoinSeconds is the time to activation (the joiner routes writes).
	// CoverageSeconds is the time until the joiner held its whole cell;
	// Acquired reports that it did before the scaler stopped, AcquireError
	// the terminal failure otherwise.
	JoinSeconds     float64
	CoverageSeconds float64
	Acquired        bool
	AcquireError    string
	Error           string
	NewMachine      bool
	NoCapacity      bool
	TotalVNodes     int
	TotalMachine    int
	before          map[string]int
	Before, After   map[string]int
	donorHost       string
	finished        time.Time
	settled         bool
}

// zoneWeight is one owned zone and its live rows, as last observed.
type zoneWeight struct {
	id   protocol.ID
	rows int
}

// observation is what the sampler last saw on one vnode.
type observation struct {
	rows  int
	zones []zoneWeight
	seen  time.Time
}

// scaler is the benchmark's stand-in for the production planner and issuer.
// It watches observed rows per vnode and, past ItemsPerVNode, adds a vnode
// whose ID splits the donor's cell at the fork that donates closest to half
// its rows. New vnodes go to the machine with the most free slots; when every
// machine is full a new machine is opened, up to MaxMachines.
type scaler struct {
	mu           sync.Mutex
	latest       map[string]observation
	pending      map[string]time.Time
	blockedUntil map[string]time.Time
	joiningHosts map[string]bool
	// lastJoiner is the name of the vnode last forked from each donor. The
	// donor may split again only once that name is in its own view: Guard
	// then rises past the previous fork bit, so the next fork is a different
	// ID by construction. This is the protocol's own duplicate guard.
	lastJoiner    map[string]string
	events        []SpawnEvent
	machines      int
	joining       int
	fixture       *meshNodes
	config        Config
	start         time.Time
	cancel        context.CancelFunc
	finished      sync.WaitGroup
	lastSpawn     time.Time
	lastBlocked   string
	lastBlockedAt time.Time
	// spawnCtx outlives the load: an acquisition that started under load
	// completes within the drain budget instead of being cancelled with the
	// generator.
	spawnCtx context.Context
}

func newScaler(fixture *meshNodes, c Config, start time.Time, spawnCtx context.Context) *scaler {
	return &scaler{
		latest:       map[string]observation{},
		pending:      map[string]time.Time{},
		blockedUntil: map[string]time.Time{},
		joiningHosts: map[string]bool{},
		lastJoiner:   map[string]string{},
		machines:     max(c.Machines, 1),
		fixture:      fixture,
		config:       c,
		start:        start,
		spawnCtx:     spawnCtx,
	}
}

// observe receives the sampler's per-vnode view. Zones are kept only for
// vnodes that may need a split, to bound memory on large runs.
func (s *scaler) observe(host string, rows int, zones []zoneWeight) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rows < s.config.ItemsPerVNode/2 {
		zones = nil
	}
	s.latest[host] = observation{rows: rows, zones: zones, seen: time.Now()}
	s.settleEvents()
}

// rowsByVNode is the last observed live rows of every vnode.
func (s *scaler) rowsByVNode() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]int, len(s.latest))
	for host, o := range s.latest {
		out[host] = o.rows
	}
	return out
}

// settleEvents measures each finished spawn once every vnode it knew has been
// observed after the join: rows a non-donor lost are a steal (inserts only add
// rows, so any decrease came from a handoff); the donor's decrease is relief.
// Concurrent joins exclude every known donor host from the steal tally — two
// legitimate overlapping handoffs must not look like cross-vnode theft — and
// ignore hosts that were empty in the before snapshot (joiners already
// enabled by a sibling spawn).
func (s *scaler) settleEvents() {
	allDonors := map[string]bool{}
	for i := range s.events {
		if host := s.events[i].donorHost; host != "" {
			allDonors[host] = true
		}
	}
	for i := range s.events {
		event := &s.events[i]
		if event.settled || event.finished.IsZero() || event.Name == "" {
			continue
		}
		complete := true
		for host := range event.before {
			if o, ok := s.latest[host]; !ok || !o.seen.After(event.finished) {
				complete = false
				break
			}
		}
		if !complete {
			continue
		}
		event.After = map[string]int{}
		event.Before = event.before
		for host, before := range event.before {
			event.After[host] = s.latest[host].rows
			lost := before - s.latest[host].rows
			if host == event.donorHost {
				event.DonorLostRows = lost
			} else if lost > 0 && before > 0 && !allDonors[host] {
				event.StolenRows += lost
			}
		}
		event.settled = true
	}
}

func (s *scaler) run(ctx context.Context) {
	if s.config.ItemsPerVNode <= 0 || s.config.ScaleSeconds <= 0 {
		return
	}
	ctx, s.cancel = context.WithCancel(ctx)
	s.finished.Add(1)
	go func() {
		defer s.finished.Done()
		ticker := time.NewTicker(time.Duration(s.config.ScaleSeconds * float64(time.Second)))
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			if ctx.Err() != nil {
				return
			}
			s.step()
		}
	}()
}

// stop ends the policy loop and waits for an in-flight spawn to finish.
func (s *scaler) stop() {
	if s.cancel != nil {
		s.cancel()
	}
	s.finished.Wait()
}

func (s *scaler) spawns() []SpawnEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]SpawnEvent(nil), s.events...)
}

// In-flight bookkeeping. joining and joiningHosts are written only by the
// two transitions below, under s.mu, so the state graph per donor host is:
//
//	IDLE --beginJoinLocked--> ACTIVATING, joining=1
//	ACTIVATING --endJoin----> IDLE, joining=0
//
// ACTIVATING lasts until the joiner is active (ACT-1), not until it covers
// its cell: coverage proceeds in the fixture's acquisition goroutine, and the
// donor becomes eligible again through the protocol's view (lastJoiner), not
// through this bookkeeping. TestScalerBookkeepingStateGraph explores the
// interleavings for two hosts.

// canPickLocked is true when the serialized activation slot is free.
func (s *scaler) canPickLocked() bool {
	if s.joining >= 1 {
		return false
	}
	if s.config.MaxAcquiring > 0 {
		acquiring := 0
		for _, v := range s.fixture.snapshot() {
			if !v.spawned || v.acquired == nil {
				continue
			}
			select {
			case <-v.acquired:
			default:
				acquiring++
			}
		}
		if acquiring >= s.config.MaxAcquiring {
			return false
		}
	}
	return true
}

// busyLocked is true while host has a spawn waiting for activation.
func (s *scaler) busyLocked(host string) bool {
	return s.joiningHosts[host]
}

func (s *scaler) beginJoinLocked(host string) {
	s.joining++
	s.joiningHosts[host] = true
}

// endJoin releases the serialized slot once the joiner is active or the
// spawn failed. pending asks for a fresh observation before the donor is
// considered again.
func (s *scaler) endJoin(host string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.joining--
	delete(s.joiningHosts, host)
	s.pending[host] = time.Now()
}

// deferHost skips host for one policy tick without recording an event.
func (s *scaler) deferHost(host string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blockedUntil[host] = time.Now().Add(time.Duration(s.config.ScaleSeconds * float64(time.Second)))
}

// step picks donors above the limit that are not already being split.
// Activations are serialized (one at a time) so a burst of hot vnodes does
// not open several machines in the same tick; nothing waits for coverage.
func (s *scaler) step() {
	s.mu.Lock()
	if !s.canPickLocked() {
		s.mu.Unlock()
		return
	}
	var donor *vnode
	var seen observation
	for _, v := range s.fixture.snapshot() {
		host := v.service.Self.Host
		if s.busyLocked(host) || time.Now().Before(s.blockedUntil[host]) {
			continue
		}
		o := s.latest[host]
		if o.rows <= s.config.ItemsPerVNode || len(o.zones) == 0 {
			continue
		}
		// A donor is eligible again only once it has been observed after its
		// previous spawn; deciding on stale rows would split it for nothing.
		if since, ok := s.pending[host]; ok && !o.seen.After(since) {
			continue
		}
		if donor == nil || o.rows > seen.rows {
			donor, seen = v, o
		}
	}
	if donor == nil {
		s.mu.Unlock()
		return
	}
	host := donor.service.Self.Host
	s.beginJoinLocked(host)
	s.mu.Unlock()

	// finished already counts the ticker goroutine calling step, so this
	// Add(1) never races a Wait on a zero counter.
	s.finished.Add(1)
	go func(donor *vnode, seen observation, host string) {
		defer s.finished.Done()
		defer s.endJoin(host)
		s.runSpawn(donor, seen)
	}(donor, seen, host)
}

// ownedZones keeps the observed zones the view still assigns to donor. Zones
// already assigned to a previous joiner are on their way out and must not
// count towards another split of the same donor.
func ownedZones(view *protocol.View, donor protocol.ID, zones []zoneWeight) ([]zoneWeight, int) {
	owned := make([]zoneWeight, 0, len(zones))
	rows := 0
	for _, z := range zones {
		if view.Owner(z.id) != donor {
			continue
		}
		owned = append(owned, z)
		rows += z.rows
	}
	return owned, rows
}

func (s *scaler) runSpawn(donor *vnode, seen observation) {
	host := donor.service.Self.Host
	event := SpawnEvent{Seconds: time.Since(s.start).Seconds(), Donor: donor.service.VNode.Name, DonorRows: seen.rows}
	machine, fresh, ok := s.placement()
	if !ok {
		event.NoCapacity = true
		s.record(event)
		return
	}
	event.Machine, event.NewMachine = machine, fresh
	replica, err := donor.service.Store.CausalRouting()
	if err != nil {
		event.Error = err.Error()
		s.record(event)
		return
	}
	view := replica.Current()
	// Protocol guard against duplicate forks: the donor's previous joiner must
	// be in the very view splitID will use. Once it is, Guard(donor) exceeds
	// the previous fork bit and the next fork is a different ID.
	s.mu.Lock()
	previous := s.lastJoiner[host]
	s.mu.Unlock()
	if previous != "" && !view.HasName(previous) {
		s.deferHost(host)
		return
	}
	owned, rows := ownedZones(view, donor.service.VNode.ID, seen.zones)
	if rows <= s.config.ItemsPerVNode || len(owned) == 0 {
		// The observed rows include zones the view already gave away.
		s.deferHost(host)
		return
	}
	event.DonorRows = rows
	event.OwnedZones, event.ExaminedBits, event.NonEmptyBits, event.BalancedBits = splitBitDiagnostics(view, donor.service.VNode, owned)
	id, fork, guard, donate, keep, err := splitID(view, donor.service.VNode, owned)
	event.GuardBit = guard
	if err != nil {
		event.Error = "no safe fork: " + err.Error()
		s.mu.Lock()
		s.blockedUntil[host] = time.Now().Add(30 * time.Second)
		s.mu.Unlock()
		s.record(event)
		return
	}
	event.ForkBit, event.DonateRows, event.KeepRows, event.Name = fork, donate, keep, protocol.EncodeName(id)
	begin := time.Now()
	if orphan := s.fixture.memberByName(event.Name); orphan != nil {
		// This fork is already open but never activated (its acquisition ended
		// on a non-transient error). Two donors cannot compute the same fork —
		// their fork IDs differ at the bit where the donors differ — so this
		// is the same donor's orphan: drive its join again instead of opening
		// a second member with the same name, which would make two holders
		// for one vnode.
		event.Error = "reacquiring orphaned fork"
		event.before, event.donorHost = s.rowsByVNode(), host
		s.fixture.reacquire(s.spawnCtx, orphan)
		s.watchCoverage(s.record(event), orphan, begin)
		return
	}
	before := s.rowsByVNode()
	v, err := s.fixture.spawn(s.spawnCtx, machine, id)
	event.JoinSeconds = time.Since(begin).Seconds()
	if err != nil {
		event.Error = err.Error()
	}
	event.before, event.donorHost = before, host
	if fresh {
		s.mu.Lock()
		s.machines++
		s.mu.Unlock()
	}
	if err == nil {
		s.mu.Lock()
		s.lastJoiner[host] = event.Name
		s.mu.Unlock()
	}
	index := s.record(event)
	if v != nil {
		s.watchCoverage(index, v, begin)
	}
}

// watchCoverage completes the spawn event once the joiner's background
// acquisition ends. Relief and steal are measured from that point
// (settleEvents), and stop() waits for it so the audit sees a settled
// topology.
func (s *scaler) watchCoverage(index int, v *vnode, begin time.Time) {
	// Called from a spawn goroutine that holds a finished count.
	s.finished.Add(1)
	go func() {
		defer s.finished.Done()
		<-v.acquired
		s.mu.Lock()
		defer s.mu.Unlock()
		if index < 0 || index >= len(s.events) {
			return
		}
		event := &s.events[index]
		event.CoverageSeconds = time.Since(begin).Seconds()
		event.finished = time.Now()
		if v.acquireErr == nil {
			event.Acquired = true
		} else {
			event.AcquireError = v.acquireErr.Error()
		}
	}()
}

func splitBitDiagnostics(view *protocol.View, donor protocol.VNodeDescriptor, zones []zoneWeight) (owned, examined, nonEmpty, balanced int) {
	guard := int(protocol.Guard(view, donor.ID))
	owned = len(zones)
	total := 0
	for _, zone := range zones {
		total += max(zone.rows, 1)
	}
	for bit := guard; bit < protocol.Size*8; bit++ {
		examined++
		moved := 0
		for _, zone := range zones {
			if bitOf(zone.id, bit) != bitOf(donor.ID, bit) {
				moved += max(zone.rows, 1)
			}
		}
		if moved == 0 || moved >= total {
			continue
		}
		nonEmpty++
		if (total-moved)*5 >= total {
			balanced++
		}
	}
	return
}

// record appends the event and returns its index, so a background
// acquisition can report its outcome into it later.
func (s *scaler) record(event SpawnEvent) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	event.TotalVNodes = s.fixture.len()
	event.TotalMachine = s.machines
	s.events = append(s.events, event)
	index := len(s.events) - 1
	s.lastSpawn = time.Now()
	if event.Error != "" {
		signature := fmt.Sprintf("%s|%d|%d|%d|%d|%s", event.Donor, event.GuardBit, event.OwnedZones, event.NonEmptyBits, event.BalancedBits, event.Error)
		if signature != s.lastBlocked || time.Since(s.lastBlockedAt) >= 10*time.Second {
			fmt.Fprintf(os.Stderr, "scale-blocked donor=%s rows=%d zones=%d guard=%d examined=%d nonempty=%d balanced=%d err=%q\n", event.Donor, event.DonorRows, event.OwnedZones, event.GuardBit, event.ExaminedBits, event.NonEmptyBits, event.BalancedBits, event.Error)
			s.lastBlocked = signature
			s.lastBlockedAt = time.Now()
		}
	}
	return index
}

// placement returns the machine for the next vnode: the one with the fewest
// vnodes among those under MaxVNodesPerMachine, otherwise a new machine.
// When MaxMachines is unlimited, a new machine is opened as soon as every
// existing machine already hosts at least one vnode and the least-loaded has
// reached half the per-machine cap (minimum 1): packing five Bolt DBs onto
// one host before opening the next starves write parallelism under load.
func (s *scaler) placement() (machine int, fresh bool, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	counts := make([]int, s.machines)
	for _, v := range s.fixture.snapshot() {
		if v.machine < len(counts) {
			counts[v.machine]++
		}
	}
	best, bestCount := -1, 0
	for m, count := range counts {
		if count < s.config.MaxVNodesPerMachine && (best < 0 || count < bestCount) {
			best, bestCount = m, count
		}
	}
	packBeforeSpread := max(1, s.config.MaxVNodesPerMachine/2)
	if s.config.MaxMachines == 0 && best >= 0 && bestCount >= packBeforeSpread && len(counts) > 0 {
		full := true
		for _, count := range counts {
			if count < 1 {
				full = false
				break
			}
		}
		if full {
			return s.machines, true, true
		}
	}
	if best >= 0 {
		return best, false, true
	}
	if s.config.MaxMachines == 0 || s.machines < s.config.MaxMachines {
		return s.machines, true, true
	}
	return 0, false, false
}

// splitID builds the joiner's ID with the protocol's own safe-split rule
// (HOT-1): the fork bit must be at least Guard(donor) = 1 + the longest common
// prefix the donor shares with any other vnode, so the joiner's XOR cell lies
// inside the donor's cell and no other vnode loses a key. Among the safe forks
// it takes the one donating closest to half the donor's rows, then follows
// the heaviest donated zone. ValidatePlan proves the containment on the whole
// key space and returns ErrExternalSteal otherwise; that plan is refused.
func splitID(view *protocol.View, donor protocol.VNodeDescriptor, zones []zoneWeight) (protocol.ID, int, int, int, int, error) {
	ids := make([][]byte, len(zones))
	weights := make([]int, len(zones))
	stats := make([]protocol.ZoneStats, len(zones))
	for i, z := range zones {
		ids[i] = z.id.Bytes()
		weights[i] = z.rows
		stats[i] = protocol.ZoneStats{Zone: protocol.ZoneKey{ID: z.id}, Items: int64(z.rows)}
	}
	guard := int(protocol.Guard(view, donor.ID))
	candidates := protocol.LoadSplitForkCandidates(donor.ID.Bytes(), ids, weights)
	total := 0
	for _, weight := range weights {
		total += max(weight, 1)
	}
	// Preserve future split depth. Closest-to-half alone can jump directly to
	// bit 95; the resulting sibling pair has guard 96 and can never split
	// again. Prefer the shallowest safe candidate where both sides retain at
	// least 20%, then use balance only as a tie-breaker.
	sort.SliceStable(candidates, func(i, j int) bool {
		iBalanced := candidates[i].Donate*5 >= total
		jBalanced := candidates[j].Donate*5 >= total
		if iBalanced != jBalanced {
			return iBalanced
		}
		if candidates[i].ForkBit != candidates[j].ForkBit {
			return candidates[i].ForkBit < candidates[j].ForkBit
		}
		iError := candidates[i].Donate*2 - total
		if iError < 0 {
			iError = -iError
		}
		jError := candidates[j].Donate*2 - total
		if jError < 0 {
			jError = -jError
		}
		return iError < jError
	})
	var lastErr error
	for _, c := range candidates {
		if c.ForkBit < guard {
			continue
		}
		if c.Donate*5 < total {
			continue
		}
		id, err := protocol.HotSplitAddress(donor.ID, uint8(c.ForkBit))
		if err != nil || id == donor.ID {
			continue
		}
		plan := protocol.TopologyPlan{BaseDigest: view.Digest, Donor: donor.ID, Add: []protocol.VNodeDescriptor{{ID: id, Name: protocol.EncodeName(id)}}, Reason: protocol.ReasonHotSplit}
		validated, err := protocol.ValidatePlan(view, plan, stats)
		if err != nil {
			lastErr = err
			continue
		}
		donate := 0
		for _, change := range validated.Changes {
			if change.OldOwner == donor.ID {
				donate += int(change.Items)
			}
		}
		return id, c.ForkBit, guard, donate, c.Keep, nil
	}
	if lastErr == nil {
		lastErr = protocol.ErrSafeSplitInsufficient
	}
	return protocol.ID{}, 0, guard, 0, 0, lastErr
}

func bitOf(id protocol.ID, bit int) byte {
	return (id[bit/8] >> (7 - uint(bit%8))) & 1
}

// zoneWeights folds an inventory into per-zone live rows for the scaler.
func zoneWeights(snapshots []zoneRows) []zoneWeight {
	out := make([]zoneWeight, 0, len(snapshots))
	for _, z := range snapshots {
		if z.rows > 0 {
			out = append(out, zoneWeight{id: z.id, rows: z.rows})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].rows > out[j].rows })
	return out
}

type zoneRows struct {
	id   protocol.ID
	rows int
}
