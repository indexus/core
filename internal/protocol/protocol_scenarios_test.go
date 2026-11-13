package protocol

import (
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

// Pack §11 D9 / O3 — FORWARD_ONLY is not V_active.
func TestScenarioAdversarialStaleDonorNotAuthoritative(t *testing.T) {
	d := &VNode{Name: "D", State: VNodeForwardOnly}
	if d.ParticipatesInXOR() {
		t.Fatal("FORWARD_ONLY residual must not be V_active")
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
