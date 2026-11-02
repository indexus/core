package protocol

import (
	"bytes"
	"sync"
	"sync/atomic"
	"testing"
)

// Pack §11 C / C1 — cluster near cap: concurrent admits never overshoot C.
func TestScenarioPessimisticNearCapNoOvershoot(t *testing.T) {
	const C int64 = 1000
	m := NewMachine("m", C)
	if err := m.AdmitInsert(900); err != nil { // 90 %
		t.Fatal(err)
	}
	var ok atomic.Int64
	var wg sync.WaitGroup
	wg.Add(32)
	for i := 0; i < 32; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				if err := m.AdmitInsert(5); err == nil {
					ok.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	if m.Counters().PhysicalLoad() > C {
		t.Fatalf("overshoot C: load=%d", m.Counters().PhysicalLoad())
	}
	if m.Counters().PhysicalLoad() != 900+5*ok.Load() {
		t.Fatalf("load=%d admitted extra=%d", m.Counters().PhysicalLoad(), ok.Load())
	}
}

// Pack §11 A vs C vs D4 — ρ headroom.
func TestScenarioMirrorRhoLadder(t *testing.T) {
	if err := MirrorCatchupOK(0.3, 1); err != nil {
		t.Fatal("optimistic ρ<0.3 must catch up")
	}
	if err := MirrorCatchupOK(0.85, 1); err != nil {
		t.Fatal("pessimistic ρ=0.85 < 1 must still be feasible")
	}
	if err := MirrorCatchupOK(0.99, 1); err != nil {
		t.Fatal("ρ=0.99 < 1 is feasible, even if READY time explodes")
	}
	if err := MirrorCatchupOK(1, 1); err == nil {
		t.Fatal("adversarial D4: ρ=1 must abort")
	}
	if err := MirrorCatchupOK(1.2, 1); err == nil {
		t.Fatal("adversarial D4: ρ>1 must abort")
	}
}

// Pack §11 D2 / C4 — insert at Available=0 is not ACKed.
func TestScenarioAdversarialAtomicSizeAndEmptyAvailable(t *testing.T) {
	m := NewMachine("m", 10)
	if err := m.AdmitInsert(10); err != nil {
		t.Fatal(err)
	}
	if err := m.AdmitInsert(1); err == nil {
		t.Fatal("Available=0 must refuse insert (C4 / D2)")
	}
}

// Pack §11 D5 / §07 §8 — MATERIALIZE after freeze parks.
func TestScenarioAdversarialMaterializeDuringFreeze(t *testing.T) {
	h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "a"}}
	if err := h.BeginSnapshot(1); err != nil {
		t.Fatal(err)
	}
	if err := h.AllowMaterialize(); err != nil {
		t.Fatal("before freeze MATERIALIZE must be allowed (mirrored)")
	}
	if err := h.Converge(); err != nil {
		t.Fatal(err)
	}
	if err := h.Freeze(1); err != nil {
		t.Fatal(err)
	}
	if err := h.AllowMaterialize(); err == nil {
		t.Fatal("after freeze MATERIALIZE must park")
	}
}

// Pack §11 D8 — crash at each phase, V_active unchanged.
func TestScenarioAdversarialCrashEachHandoffPhase(t *testing.T) {
	drive := func(until int) *ZoneHandoff {
		t.Helper()
		h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "z"}}
		steps := []func(*ZoneHandoff) error{
			func(h *ZoneHandoff) error { return h.BeginSnapshot(1) },
			func(h *ZoneHandoff) error { return h.MirrorApply(2) },
			func(h *ZoneHandoff) error { return h.Converge() },
			func(h *ZoneHandoff) error { return h.Freeze(2) },
		}
		for i := 0; i <= until; i++ {
			if err := steps[i](h); err != nil {
				t.Fatalf("drive %d: %v", i, err)
			}
		}
		return h
	}
	for until := 0; until < 4; until++ {
		h := drive(until)
		h.Abort()
		if h.Ready() {
			t.Fatal("crash recovered into READY")
		}
		j := &VNode{Name: "J", State: VNodeShadow}
		if j.ParticipatesInXOR() {
			t.Fatal("O2: SHADOW joined XOR after crash")
		}
	}
}

// Pack §11 D9 / O3 — FORWARD_ONLY is not V_active.
func TestScenarioAdversarialStaleDonorNotAuthoritative(t *testing.T) {
	d := &VNode{Name: "D", State: VNodeForwardOnly}
	if d.ParticipatesInXOR() {
		t.Fatal("FORWARD_ONLY residual must not be V_active")
	}
}

// Pack §09 §4 — residual donor freeze (not an XOR rewrite).
func TestScenarioPessimisticResidualMoveFreeze(t *testing.T) {
	id := []byte{1, 2, 3}
	v := &VNode{ID: append([]byte(nil), id...), Name: "V", State: VNodeActiveAnchor, Host: "A"}
	from := NewMachine("A", 100)
	to := NewMachine("B", 100)
	third := NewMachine("C", 100)
	if err := from.AdmitInsert(8); err != nil {
		t.Fatal(err)
	}
	if err := MoveHost(v, from, to, 8); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(v.ID, id) {
		t.Fatal("MOVE changed vnode id")
	}
	v2 := &VNode{ID: []byte{9}, Name: "W", State: VNodeActiveAnchor, Host: "A"}
	if err := from.AdmitInsert(4); err != nil {
		t.Fatal(err)
	}
	if err := MoveHost(v2, from, third, 4); err == nil {
		t.Fatal("second disk MOVE from residual donor must freeze")
	}
}

func TestScenarioTwoDonorsReserveSameTarget(t *testing.T) {
	target := NewMachine("t", 10)
	var wg sync.WaitGroup
	var ok atomic.Int64
	wg.Add(2)
	for i := 0; i < 2; i++ {
		go func() {
			defer wg.Done()
			if err := target.ReserveIncoming(8); err == nil {
				ok.Add(1)
			}
		}()
	}
	wg.Wait()
	if ok.Load() != 1 {
		t.Fatalf("successful reservations=%d want 1", ok.Load())
	}
	if target.Counters().PhysicalLoad() > 10 {
		t.Fatal("overshoot C")
	}
}
