package protocol

import (
	"fmt"
	"sort"
	"sync"
)

// OpenMirrorThenSnapshot is the capture invariant: mirror must be open
// before the snapshot boundary is published.
func (m *Move) OpenMirrorThenSnapshot(seq uint64) error {
	if m == nil || m.Pipeline == nil {
		return fmt.Errorf("nil move")
	}
	if err := m.Pipeline.BeginSnapshot(seq); err != nil {
		return err
	}
	m.State = Copying
	if !m.Pipeline.MirrorOpen {
		m.Abort()
		return fmt.Errorf("mirror must open before snapshot")
	}
	return nil
}

// State of one zone Move. READY != OWNER.
type State uint8

const (
	Planned State = iota
	Snapshotting
	Copying
	Mirroring
	Ready
	Frozen
	IntentPersisted
	Activated
	Draining
	Done
	Aborted
)

func (s State) String() string {
	switch s {
	case Planned:
		return "PLANNED"
	case Snapshotting:
		return "SNAPSHOTTING"
	case Copying:
		return "COPYING"
	case Mirroring:
		return "MIRRORING"
	case Ready:
		return "READY"
	case Frozen:
		return "FROZEN"
	case IntentPersisted:
		return "INTENT"
	case Activated:
		return "ACTIVATED"
	case Draining:
		return "DRAINING"
	case Done:
		return "DONE"
	case Aborted:
		return "ABORTED"
	default:
		return "UNKNOWN"
	}
}

// Move is one zone snapshot→mirror→READY. It does not change V_active.
type Move struct {
	Zone     ZoneKey
	Donor    string
	Receiver string
	Pipeline *ZoneHandoff
	State    State
}

func NewMove(zone ZoneKey, donor, receiver string) *Move {
	return &Move{
		Zone:     zone,
		Donor:    donor,
		Receiver: receiver,
		Pipeline: &ZoneHandoff{
			Zone:     Key{Collection: zone.Collection, Location: zone.Location},
			Donor:    donor,
			Receiver: receiver,
		},
		State: Planned,
	}
}

func (m *Move) Prepared() bool {
	return m != nil && m.Pipeline != nil && m.Pipeline.Prepared()
}

func (m *Move) Ready() bool {
	return m != nil && m.Pipeline != nil && m.Pipeline.Ready()
}

func (m *Move) Abort() {
	if m == nil {
		return
	}
	m.Pipeline.Abort()
	m.State = Aborted
}

// HandoffPhase is the data-plane pipeline. READY means bytes are caught up
// through freeze barrier F; it does NOT mean the receiver is in V_active.
//
//	snapshot → copy → mirror → converge → freeze → READY
//
// docs/protocol/07-handoff-read-consistency.md
type HandoffPhase int

const (
	HandoffIdle HandoffPhase = iota
	HandoffSnapshot
	HandoffCopy
	HandoffMirror
	HandoffConverged
	HandoffFrozen
	HandoffReady
)

func (p HandoffPhase) String() string {
	switch p {
	case HandoffIdle:
		return "IDLE"
	case HandoffSnapshot:
		return "SNAPSHOT"
	case HandoffCopy:
		return "COPY"
	case HandoffMirror:
		return "MIRROR"
	case HandoffConverged:
		return "CONVERGED"
	case HandoffFrozen:
		return "FROZEN"
	case HandoffReady:
		return "READY"
	default:
		return "UNKNOWN"
	}
}

// ZoneHandoff is one zone's copy pipeline. Donor remains write leader until
// fenced activation of the vnode that will capture this zone.
type ZoneHandoff struct {
	Zone        Key
	Donor       string
	Receiver    string
	Phase       HandoffPhase
	SnapshotSeq uint64
	FreezeSeq   uint64
	AppliedSeq  uint64
	MirrorOpen  bool
	Frozen      bool
	mu          sync.Mutex
}

func (h *ZoneHandoff) BeginSnapshot(seq uint64) error {
	if h.Phase != HandoffIdle && h.Phase != HandoffSnapshot {
		return fmt.Errorf("begin snapshot from %s", h.Phase)
	}
	h.SnapshotSeq = seq
	h.MirrorOpen = true
	h.Phase = HandoffCopy
	return nil
}

// MirrorApply accepts mutations with seq > SnapshotSeq. A hole is refused.
func (h *ZoneHandoff) MirrorApply(seq uint64) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.MirrorOpen {
		return fmt.Errorf("mirror closed")
	}
	if seq <= h.SnapshotSeq {
		return fmt.Errorf("seq %d belongs to snapshot, not mirror", seq)
	}
	if h.Frozen && seq > h.FreezeSeq {
		return fmt.Errorf("seq %d after freeze %d", seq, h.FreezeSeq)
	}
	// Replay of a seq already in (S, AppliedSeq] is the same state.
	if h.AppliedSeq != 0 && seq <= h.AppliedSeq {
		return nil
	}
	next := h.SnapshotSeq + 1
	if h.AppliedSeq != 0 {
		next = h.AppliedSeq + 1
	}
	if seq != next {
		return fmt.Errorf("mirror hole: want %d got %d", next, seq)
	}
	h.AppliedSeq = seq
	h.Phase = HandoffMirror
	return nil
}

func (h *ZoneHandoff) Converge() error {
	if h.Phase != HandoffMirror && h.Phase != HandoffCopy {
		return fmt.Errorf("converge from %s", h.Phase)
	}
	h.Phase = HandoffConverged
	return nil
}

func (h *ZoneHandoff) Freeze(f uint64) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.Phase != HandoffConverged && h.Phase != HandoffMirror {
		return fmt.Errorf("freeze from %s", h.Phase)
	}
	if f < h.SnapshotSeq {
		return fmt.Errorf("freeze before snapshot")
	}
	if h.AppliedSeq > f {
		return fmt.Errorf("freeze F=%d behind applied %d", f, h.AppliedSeq)
	}
	if f > h.SnapshotSeq && h.AppliedSeq < f {
		return fmt.Errorf("freeze F=%d leaves a mirror hole at applied %d", f, h.AppliedSeq)
	}
	h.FreezeSeq = f
	h.Frozen = true
	h.Phase = HandoffFrozen
	return nil
}

func (h *ZoneHandoff) ReceiverAck(f uint64) error {
	if !h.Frozen || h.Phase != HandoffFrozen {
		return fmt.Errorf("ack before freeze")
	}
	if f != h.FreezeSeq {
		return fmt.Errorf("ack F=%d want %d", f, h.FreezeSeq)
	}
	caughtUp := h.AppliedSeq >= f || (h.AppliedSeq == 0 && f == h.SnapshotSeq)
	if !caughtUp {
		return fmt.Errorf("receiver behind freeze: applied %d F %d", h.AppliedSeq, f)
	}
	h.Phase = HandoffReady
	return nil
}

func (h *ZoneHandoff) Prepared() bool {
	if h == nil {
		return false
	}
	switch h.Phase {
	case HandoffConverged, HandoffFrozen, HandoffReady:
		return true
	default:
		return false
	}
}

func (h *ZoneHandoff) Ready() bool {
	return h != nil && h.Phase == HandoffReady
}

// CoveredThroughF is MUT-1. Snapshot is seq ≤ S. Mirror is S < seq ≤ F.
// Together they are [1, F] with no hole. CUTOVER_READY is refused otherwise.
func (h *ZoneHandoff) CoveredThroughF() bool {
	if h == nil || h.Phase != HandoffReady || h.FreezeSeq < h.SnapshotSeq {
		return false
	}
	if h.FreezeSeq == h.SnapshotSeq {
		return h.AppliedSeq == 0 || h.AppliedSeq <= h.SnapshotSeq
	}
	return h.AppliedSeq >= h.FreezeSeq
}

// Abort returns the pipeline to IDLE without touching V_active. Used for ρ
// divergence and crash-at-phase (docs/protocol/07-handoff-read-consistency.md §3).
func (h *ZoneHandoff) Abort() {
	if h == nil {
		return
	}
	h.Phase = HandoffIdle
	h.MirrorOpen = false
	h.Frozen = false
	h.AppliedSeq = 0
	h.FreezeSeq = 0
}

// AllowMaterialize is the parent-gate for creating a GPS child. After freeze
// the mutation must be parked, not mirrored (docs/protocol/07 §8).
func (h *ZoneHandoff) AllowMaterialize() error {
	if h == nil {
		return fmt.Errorf("nil handoff")
	}
	if h.Frozen || h.Phase == HandoffFrozen || h.Phase == HandoffReady {
		return fmt.Errorf("parent frozen: child MATERIALIZE parked")
	}
	return nil
}

// ErrRhoDiverged means the mirror cannot catch up: abandon without owner change.
var ErrRhoDiverged = fmt.Errorf("mirror ρ ≥ 1")

// MirrorCatchupOK is ρ = λ_writes / μ_drain < 1.
func MirrorCatchupOK(writeRate, drainRate float64) error {
	if drainRate <= 0 || writeRate >= drainRate {
		return ErrRhoDiverged
	}
	return nil
}

// Activation is a fenced membership change. All zones the new vnode(s) will
// capture MUST be READY first. Zone-by-zone activation is forbidden.
type Activation struct {
	IntentID   string
	Generation uint64
	NewNames   []string
	Zones      []Key
}

func (a *Activation) CanCommit(ready map[Key]bool) error {
	if a == nil || a.IntentID == "" {
		return fmt.Errorf("missing intent")
	}
	for _, z := range a.Zones {
		if !ready[z] {
			return fmt.Errorf("zone %s/%s not READY", z.Collection, z.Location)
		}
	}
	return nil
}

// MoveHost is MOVE: same vnode ID, same XOR owners, different machine.
func MoveHost(v *VNode, from, to *Machine, load int64) error {
	if v == nil || from == nil || to == nil {
		return fmt.Errorf("nil move")
	}
	if v.Host != from.ID {
		return fmt.Errorf("vnode host %s ≠ donor %s", v.Host, from.ID)
	}
	if from.ID == to.ID {
		return fmt.Errorf("move to same host")
	}
	if !from.CanDonateDiskMove() {
		return ErrResidualMoveFreeze
	}
	if err := to.ReserveIncoming(load); err != nil {
		return err
	}
	if err := to.ConvertReservedToStaging(load); err != nil {
		return err
	}
	if err := to.ActivateStaging(load); err != nil {
		return err
	}
	if err := from.DemoteOwnedToResidual(load); err != nil {
		_ = to.DemoteOwnedToResidual(load) // best-effort rollback of owned
		return err
	}
	v.Host = to.ID
	return nil
}

const (
	MaxStartRho = 0.75
	AbortRho    = 1.00
)

type MirrorStats struct {
	ArrivalRate float64
	DrainRate   float64
	Backlog     int64
}

func (s MirrorStats) Rho() float64 {
	if s.DrainRate <= 0 {
		return AbortRho
	}
	return s.ArrivalRate / s.DrainRate
}

func (s MirrorStats) CatchupOK() error {
	return MirrorCatchupOK(s.ArrivalRate, s.DrainRate)
}

func (s MirrorStats) AllowStart() bool {
	return s.Rho() < MaxStartRho
}

// FreezeGate serializes writes against the freeze barrier F.
// A write is either ≤F and mirrored, or >F and parked. There is no gap.
type FreezeGate struct {
	mu       sync.Mutex
	frozen   bool
	F        uint64
	last     uint64
	mirrored map[uint64]struct{}
	parked   map[uint64]struct{}
}

func NewFreezeGate() *FreezeGate {
	return &FreezeGate{
		mirrored: make(map[uint64]struct{}),
		parked:   make(map[uint64]struct{}),
	}
}

func (g *FreezeGate) Write(seq uint64) {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.frozen {
		if seq > g.F {
			g.parked[seq] = struct{}{}
			return
		}
		g.mirrored[seq] = struct{}{}
		return
	}
	if seq > g.last {
		g.last = seq
	}
	g.mirrored[seq] = struct{}{}
}

func (g *FreezeGate) Freeze() uint64 {
	if g == nil {
		return 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.F = g.last
	g.frozen = true
	return g.F
}

func (g *FreezeGate) Fate(seq uint64) (mirrored, parked bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	_, mirrored = g.mirrored[seq]
	_, parked = g.parked[seq]
	return mirrored, parked
}

func (g *FreezeGate) Barrier() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.F
}

// Intent is the durable topology mutation. After Persist, Abort is forbidden.
type Intent struct {
	Component  ComponentID
	BaseDigest [32]byte
	Delta      Delta
	Barriers   map[Key]uint64
}

func (c *ActivationComponent) BuildIntent() Intent {
	barriers := make(map[Key]uint64, len(c.Moves))
	for id, m := range c.Moves {
		if m.Pipeline != nil {
			barriers[id] = m.Pipeline.FreezeSeq
		}
	}
	base := [32]byte{}
	if c.OldView != nil {
		base = c.OldView.Digest
	}
	return Intent{
		Component:  c.ID,
		BaseDigest: base,
		Delta:      c.Delta,
		Barriers:   barriers,
	}
}

func (i Intent) Persist() {
	// Marker for recovery: callers set IntentPersisted on the component.
}

// ErrIntentSealed means the component already persisted intent; Abort is forbidden.
var ErrIntentSealed = fmt.Errorf("intent persisted; abort forbidden")

func (c *ActivationComponent) Abort() error {
	if c == nil {
		return nil
	}
	if c.IntentPersisted {
		return ErrIntentSealed
	}
	for _, m := range c.Moves {
		m.Abort()
	}
	c.State = Aborted
	return nil
}

// RankByPriority sorts moves by caller-supplied score (higher first).
func RankByPriority(moves []*Move, score func(*Move) float64) {
	sort.SliceStable(moves, func(i, j int) bool {
		si, sj := score(moves[i]), score(moves[j])
		if si != sj {
			return si > sj
		}
		return moves[i].Zone.Location > moves[j].Zone.Location
	})
}
