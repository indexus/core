package benchmark

import (
	"context"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// The scaler's bookkeeping is one serialized activation slot. This test
// enumerates every interleaving of its transitions for two donor hosts
// against the real methods (canPickLocked, busyLocked, beginJoinLocked,
// endJoin) while the fixture-side acquisition of each joiner runs
// independently, and checks the invariants the design relies on: the slot
// counts exactly the spawn goroutines, a host in flight is busy, nothing
// leaks at quiescence, and a second donor can split while the first joiner
// is still covering its cell.

type hostPhase uint8

const (
	phaseIdle       hostPhase = iota // no spawn goroutine for this host
	phaseActivating                  // runSpawn waiting for activation
)

type hostModel struct {
	phase hostPhase
	// covering is true while the joiner's background acquisition runs; it
	// is independent from the scaler's bookkeeping.
	covering bool
	// visible is true once the donor's view contains its last joiner; the
	// scaler only splits a donor again in that state (protocol guard).
	visible bool
	joiner  bool // a joiner was forked from this host
}

type modelState struct {
	joining int
	J       [2]bool
	host    [2]hostModel
}

func (m modelState) key() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%d|", m.joining)
	for h := 0; h < 2; h++ {
		fmt.Fprintf(&b, "%t|%d%t%t%t|", m.J[h], m.host[h].phase, m.host[h].covering, m.host[h].visible, m.host[h].joiner)
	}
	return b.String()
}

var modelHosts = [2]string{"h0", "h1"}

func (m modelState) load() *scaler {
	s := newScaler(nil, Config{ScaleSeconds: 1}, time.Now(), context.Background())
	s.joining = m.joining
	for h := 0; h < 2; h++ {
		if m.J[h] {
			s.joiningHosts[modelHosts[h]] = true
		}
	}
	return s
}

func (m *modelState) store(s *scaler) {
	m.joining = s.joining
	for h := 0; h < 2; h++ {
		m.J[h] = s.joiningHosts[modelHosts[h]]
	}
}

type transition struct {
	name  string
	apply func(modelState) (modelState, bool)
}

func modelTransitions() []transition {
	var out []transition
	for h := 0; h < 2; h++ {
		h := h
		name := modelHosts[h]
		out = append(out,
			transition{"pick", func(m modelState) (modelState, bool) {
				if m.host[h].phase != phaseIdle {
					return m, false
				}
				// runSpawn defers the host while its last joiner is not in
				// the view; model that guard as a precondition.
				if m.host[h].joiner && !m.host[h].visible {
					return m, false
				}
				s := m.load()
				if !s.canPickLocked() || s.busyLocked(name) {
					return m, false
				}
				s.beginJoinLocked(name)
				m.store(s)
				m.host[h].phase = phaseActivating
				return m, true
			}},
			transition{"activated", func(m modelState) (modelState, bool) {
				if m.host[h].phase != phaseActivating {
					return m, false
				}
				s := m.load()
				s.endJoin(name)
				m.store(s)
				m.host[h].phase = phaseIdle
				m.host[h].covering, m.host[h].joiner, m.host[h].visible = true, true, false
				return m, true
			}},
			transition{"spawnFailed", func(m modelState) (modelState, bool) {
				if m.host[h].phase != phaseActivating {
					return m, false
				}
				s := m.load()
				s.endJoin(name)
				m.store(s)
				m.host[h].phase = phaseIdle
				return m, true
			}},
			transition{"viewLearnsJoiner", func(m modelState) (modelState, bool) {
				if !m.host[h].joiner || m.host[h].visible {
					return m, false
				}
				m.host[h].visible = true
				return m, true
			}},
			transition{"covered", func(m modelState) (modelState, bool) {
				if !m.host[h].covering {
					return m, false
				}
				m.host[h].covering = false
				return m, true
			}},
		)
	}
	return out
}

func checkInvariants(m modelState) error {
	activating := 0
	for h := 0; h < 2; h++ {
		hm := m.host[h]
		if hm.phase == phaseActivating {
			activating++
		}
		// I2: a host is busy exactly while its spawn waits for activation.
		if (hm.phase == phaseActivating) != m.J[h] {
			return fmt.Errorf("I2 host %d phase=%d busy=%t", h, hm.phase, m.J[h])
		}
	}
	// I1: the slot counts exactly the spawn goroutines alive.
	if m.joining != activating || m.joining < 0 || m.joining > 1 {
		return fmt.Errorf("I1 joining=%d activating=%d", m.joining, activating)
	}
	return nil
}

func TestScalerBookkeepingStateGraph(t *testing.T) {
	transitions := modelTransitions()
	start := modelState{}
	seen := map[string]modelState{start.key(): start}
	frontier := []modelState{start}
	edges := 0
	for len(frontier) > 0 {
		cur := frontier[0]
		frontier = frontier[1:]
		if err := checkInvariants(cur); err != nil {
			t.Fatalf("%v in state %s", err, cur.key())
		}
		for _, tr := range transitions {
			next, ok := tr.apply(cur)
			if !ok {
				continue
			}
			edges++
			if _, dup := seen[next.key()]; dup {
				continue
			}
			seen[next.key()] = next
			frontier = append(frontier, next)
		}
	}
	quiescent, overlap := 0, false
	for _, m := range seen {
		idle := m.host[0].phase == phaseIdle && m.host[1].phase == phaseIdle
		if idle {
			quiescent++
			// I3: no bookkeeping survives the spawn goroutines.
			if m.joining != 0 || m.J[0] || m.J[1] {
				t.Fatalf("leaked bookkeeping in quiescent state %s", m.key())
			}
		}
		// The property the redesign exists for: one joiner still covering
		// its cell does not stop another donor from activating a split.
		if m.host[0].covering && m.host[1].phase == phaseActivating || m.host[1].covering && m.host[0].phase == phaseActivating {
			overlap = true
		}
	}
	if !overlap {
		t.Fatal("state graph never lets a donor split while another joiner covers its cell")
	}
	t.Logf("explored %d states, %d edges, %d quiescent", len(seen), edges, quiescent)
}

// The duplicate-fork guard is the protocol's own: once the joiner is in the
// donor's view, Guard(donor) exceeds the fork bit, so splitID can never
// return the same ID again — with or without the joiner's zones having
// moved yet.
func TestSplitIDNeverRepeatsForkOnceJoinerIsInView(t *testing.T) {
	view := tree.NewView(1)
	donor := tree.VNodeDescriptor{Name: "donor", ID: tree.ID{0x80, 0x00, 1}}
	far := tree.VNodeDescriptor{Name: "far", ID: tree.ID{0x00, 0x00, 1}}
	for _, v := range []tree.VNodeDescriptor{donor, far} {
		if err := view.Add(v.Name, v.ID); err != nil {
			t.Fatal(err)
		}
	}
	var zones []zoneWeight
	for i := 0; i < 128; i++ {
		id := donor.ID
		id[1] = byte(i)
		id[2] = byte(i * 7)
		if view.Owner(id) != donor.ID {
			continue
		}
		zones = append(zones, zoneWeight{id: id, rows: 100})
	}
	first, fork, guard, _, _, err := splitID(view, donor, zones)
	if err != nil {
		t.Fatal(err)
	}
	joiner := tree.EncodeName(first)
	if err := view.Add(joiner, first); err != nil {
		t.Fatal(err)
	}
	if !view.HasName(joiner) {
		t.Fatal("joiner not in view after Add")
	}
	// Before the handoff moved anything the donor still observes every zone:
	// the scaler filters them by the view's owner before splitting again.
	owned, rows := ownedZones(view, donor.ID, zones)
	if len(owned) == 0 || len(owned) == len(zones) || rows != 100*len(owned) {
		t.Fatalf("ownedZones kept %d of %d zones, rows %d", len(owned), len(zones), rows)
	}
	for _, z := range owned {
		if view.Owner(z.id) != donor.ID {
			t.Fatalf("zone %x still counted for the donor but owned by %x", z.id, view.Owner(z.id))
		}
	}
	nextGuard := int(protocol.Guard(view, donor.ID))
	if nextGuard <= fork || nextGuard <= guard {
		t.Fatalf("guard did not rise past the fork: guard %d -> %d, fork %d", guard, nextGuard, fork)
	}
	second, fork2, _, _, _, err := splitID(view, donor, owned)
	if err != nil {
		// No safe fork left is acceptable; a repeated fork is not.
		return
	}
	if second == first || tree.EncodeName(second) == joiner {
		t.Fatalf("splitID repeated fork %s", joiner)
	}
	if fork2 <= fork {
		t.Fatalf("second fork bit %d not deeper than first %d", fork2, fork)
	}
	// Unfiltered zones must not yield the joiner's ID either: ValidatePlan
	// refuses adding an ID that is already in the view.
	if again, _, _, _, _, err := splitID(view, donor, zones); err == nil && again == first {
		t.Fatalf("splitID on stale zones repeated fork %s", joiner)
	}
}

// End-to-end: spawns return at activation and coverage completes in the
// background; the mesh must end with one member per fork, every joiner
// covered before the audit, no owner conflicts and converged summaries — the
// failure signature of the 250k run was duplicate names, owners=2 and
// SummaryConvergedSeconds=-1.
func TestScalerActivationReturnsEarlyAndForksStayUnique(t *testing.T) {
	c := testConfig()
	c.Profile, c.Items, c.JoinAt = "optimistic", 12000, 0
	c.Nodes, c.Machines, c.LatencyMS, c.UpdateSeconds, c.Summaries = 3, 3, 1, .5, true
	c.ItemsPerVNode, c.MaxVNodesPerMachine, c.MaxMachines, c.ScaleSeconds = 1500, 3, 4, .5
	c.Rates = []float64{4000}
	c.Workers, c.Writers, c.Queue, c.DrainSeconds, c.SampleSeconds, c.Capacity = 32, 3, 16384, 30, .25, 1<<30
	d, err := Generate(c)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	r, err := runKeepingFixture(context.Background(), c, d, filepath.Join(t.TempDir(), "run"), func(m *meshNodes, _ *Result) {
		for _, v := range m.snapshot() {
			names = append(names, v.service.VNode.Name)
			if v.spawned {
				select {
				case <-v.acquired:
				default:
					t.Errorf("joiner %s still acquiring at audit time", v.service.VNode.Name)
				}
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	spawned := 0
	for _, s := range r.Spawns {
		if s.Name == "" || s.Error != "" {
			continue
		}
		spawned++
		if !s.Acquired {
			t.Fatalf("spawn %s never covered its cell: %+v", s.Name, s)
		}
		if s.CoverageSeconds < s.JoinSeconds {
			t.Fatalf("spawn %s covered (%.3fs) before activating (%.3fs)", s.Name, s.CoverageSeconds, s.JoinSeconds)
		}
	}
	if spawned == 0 {
		t.Fatalf("no vnode was spawned: %+v", r.Spawns)
	}
	sort.Strings(names)
	for i := 1; i < len(names); i++ {
		if names[i] == names[i-1] {
			t.Fatalf("duplicate vnode name %s opened twice: %v", names[i], names)
		}
	}
	if r.FinalVNodes != len(names) || r.FinalVNodes != c.Nodes+spawned {
		t.Fatalf("final vnodes %d, members %d, initial %d + spawned %d", r.FinalVNodes, len(names), c.Nodes, spawned)
	}
	if r.Classification != "pass" || r.SummaryMismatches != 0 {
		t.Fatalf("class=%s ack=%d/%d rejected=%d unavailable=%d unexpected=%d load=%.2fs vnodes=%d mismatches=%d audit=%v ops=%v", r.Classification, r.ACK, c.Items, r.Rejected, r.Transient, r.Unexpected, r.LoadSeconds, r.FinalVNodes, r.SummaryMismatches, r.AuditErrors, r.OperationalErrors)
	}
	// A conflict in the first convergence sample, taken while the last
	// joins' summary edges still propagate, is transient; the final sample
	// decides (the 250k ghosts kept owners=2 through settle).
	if n := len(r.Convergence); n == 0 || r.Convergence[n-1].OwnerConflicts != 0 {
		t.Fatalf("owner conflicts after joins: %+v", r.Convergence)
	}
	t.Logf("spawned=%d vnodes=%d ack/s=%.0f", spawned, r.FinalVNodes, r.ACKPerSecond)
}

func TestScalerOptionalAcquisitionLimitWaitsForCoverage(t *testing.T) {
	done := make(chan struct{})
	fixture := &meshNodes{members: []*vnode{{spawned: true, acquired: done}}}
	s := &scaler{fixture: fixture, config: Config{MaxAcquiring: 1}}
	if s.canPickLocked() {
		t.Fatal("new acquisition admitted before coverage")
	}
	s.config.MaxAcquiring = 0
	if !s.canPickLocked() {
		t.Fatal("default must preserve overlapping coverage")
	}
	s.config.MaxAcquiring = 1
	close(done)
	if !s.canPickLocked() {
		t.Fatal("completed acquisition did not release policy budget")
	}
	s.joining = 1
	if s.canPickLocked() {
		t.Fatal("activation serialization bypassed")
	}
}
