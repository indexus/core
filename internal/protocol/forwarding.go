package protocol

import (
	"errors"
	"sync"
	"time"
)

var (
	ErrHopLimit     = errors.New("forward hop limit")
	ErrNoTrace      = errors.New("no forwarding trace")
	ErrForwardCycle = errors.New("forward cycle")
)

// MaxForwardHops is a safety bound. Correctness of FORWARD_ONLY does not
// depend on trace TTL; hop count only bounds a request.
const MaxForwardHops = 8

// Trace is a FORWARD_ONLY hint after cutover. Residual bytes are never
// served as an authoritative read (docs/protocol D10).
type Trace struct {
	Zone                ZoneKey
	RetiredAtGeneration uint64
	TargetHint          VNodeID
	CreatedAt           time.Time
	ExpiresAt           time.Time
}

// Table holds forwarding traces keyed by zone identity, not XOR address.
type Table struct {
	mu     sync.Mutex
	traces map[Key]Trace
}

func NewTable() *Table {
	return &Table{traces: make(map[Key]Trace)}
}

func (t *Table) Put(tr Trace) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.traces == nil {
		t.traces = make(map[Key]Trace)
	}
	t.traces[tr.Zone.Key()] = tr
}

func (t *Table) Get(zone Key) (Trace, bool) {
	if t == nil {
		return Trace{}, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	tr, ok := t.traces[zone]
	if !ok {
		return Trace{}, false
	}
	if !tr.ExpiresAt.IsZero() && time.Now().After(tr.ExpiresAt) {
		delete(t.traces, zone)
		return Trace{}, false
	}
	return tr, true
}

func (t *Table) Forget(zone Key) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.traces, zone)
}

// Resolve is generation-authoritative. TTL expiry is only a cache hint;
// if the trace is still recorded, a higher generation never serves residual.
func (t *Table) Resolve(zone Key, currentGen uint64) (Trace, bool) {
	if t == nil {
		return Trace{}, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	tr, ok := t.traces[zone]
	if !ok {
		return Trace{}, false
	}
	if tr.RetiredAtGeneration == 0 || currentGen < tr.RetiredAtGeneration {
		return Trace{}, false
	}
	return tr, true
}

// Forward consumes one hop of a FORWARD_ONLY trace. Residual is never
// returned; the caller must follow TargetHint or re-resolve owner().
func (t *Table) Forward(zone Key, hops int, currentGen uint64) (Trace, error) {
	if hops >= MaxForwardHops {
		return Trace{}, ErrHopLimit
	}
	tr, ok := t.Resolve(zone, currentGen)
	if !ok {
		return Trace{}, ErrNoTrace
	}
	return tr, nil
}

// WalkForwards is FWD-2. A step counts only when its retirement generation is
// strictly newer. A step that does not advance returns ErrNoTrace: the caller
// resolves the owner again. The same target at the same generation is a cycle.
// MaxForwardHops is only a bound, not the reason a short chain stops.
func WalkForwards(steps []Trace, startGen uint64) (ID, error) {
	if len(steps) == 0 {
		return ID{}, ErrNoTrace
	}
	gen := startGen
	var target ID
	seen := map[struct {
		g  uint64
		id ID
	}]struct{}{}
	for i, tr := range steps {
		if i >= MaxForwardHops {
			return ID{}, ErrHopLimit
		}
		key := struct {
			g  uint64
			id ID
		}{tr.RetiredAtGeneration, tr.TargetHint}
		if _, ok := seen[key]; ok {
			return ID{}, ErrForwardCycle
		}
		if tr.RetiredAtGeneration == 0 || tr.RetiredAtGeneration <= gen {
			return ID{}, ErrNoTrace
		}
		seen[key] = struct{}{}
		gen = tr.RetiredAtGeneration
		target = tr.TargetHint
	}
	return target, nil
}
