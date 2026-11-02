package protocol

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestMachineAccountingNeverOvershootsC(t *testing.T) {
	m := NewMachine("m1", 100)
	if err := m.AdmitInsert(40); err != nil {
		t.Fatal(err)
	}
	if err := m.ReserveIncoming(30); err != nil {
		t.Fatal(err)
	}
	if err := m.ConvertReservedToStaging(30); err != nil {
		t.Fatal(err)
	}
	if m.Counters().PhysicalLoad() != 70 {
		t.Fatalf("load=%d", m.Counters().PhysicalLoad())
	}
	if err := m.AdmitInsert(40); err == nil {
		t.Fatal("expected capacity refusal")
	}
	if err := m.ReserveIncoming(31); err == nil {
		t.Fatal("expected reservation refusal")
	}
}

func TestReservationBecomesStagingWithoutDoubleCount(t *testing.T) {
	m := NewMachine("m1", 50)
	if err := m.ReserveIncoming(20); err != nil {
		t.Fatal(err)
	}
	if err := m.ConvertReservedToStaging(20); err != nil {
		t.Fatal(err)
	}
	c := m.Counters()
	if c.ReservedIncoming != 0 || c.Staging != 20 {
		t.Fatalf("counters %+v", c)
	}
	if c.PhysicalLoad() != 20 {
		t.Fatalf("double counted? load=%d", c.PhysicalLoad())
	}
}

func TestActivationSwapsOwnedAndResidual(t *testing.T) {
	donor := NewMachine("d", 100)
	recv := NewMachine("r", 100)
	if err := donor.AdmitInsert(10); err != nil {
		t.Fatal(err)
	}
	if err := recv.ReserveIncoming(10); err != nil {
		t.Fatal(err)
	}
	if err := recv.ConvertReservedToStaging(10); err != nil {
		t.Fatal(err)
	}
	if err := recv.ActivateStaging(10); err != nil {
		t.Fatal(err)
	}
	if err := donor.DemoteOwnedToResidual(10); err != nil {
		t.Fatal(err)
	}
	if recv.Counters().Owned != 10 || recv.Counters().Staging != 0 {
		t.Fatalf("recv %+v", recv.Counters())
	}
	if donor.Counters().Owned != 0 || donor.Counters().Residual != 10 {
		t.Fatalf("donor %+v", donor.Counters())
	}
	if err := donor.DropResidual(10); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentAdmissionNeverOvershootsC(t *testing.T) {
	m := NewMachine("m1", 50)
	const workers = 32
	const attempts = 200
	var wg sync.WaitGroup
	var ok atomic.Int64
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < attempts; j++ {
				if err := m.AdmitInsert(1); err == nil {
					ok.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	if ok.Load() > 50 {
		t.Fatalf("admitted %d over C=50", ok.Load())
	}
	if m.Counters().PhysicalLoad() > 50 {
		t.Fatalf("load=%d overshoots C", m.Counters().PhysicalLoad())
	}
	if m.Counters().PhysicalLoad() != ok.Load() {
		t.Fatalf("load=%d admitted=%d", m.Counters().PhysicalLoad(), ok.Load())
	}
}

func TestTwoDonorsCannotReservePastC(t *testing.T) {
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

func TestBestDiskOfferSkipsResidualDonor(t *testing.T) {
	full := NewMachine("full", 10)
	if err := full.AdmitInsert(9); err != nil {
		t.Fatal(err)
	}
	roomy := NewMachine("roomy", 100)
	if err := roomy.AdmitInsert(1); err != nil {
		t.Fatal(err)
	}
	residual := NewMachine("residual", 100)
	if err := residual.AdmitInsert(10); err != nil {
		t.Fatal(err)
	}
	if err := residual.DemoteOwnedToResidual(10); err != nil {
		t.Fatal(err)
	}
	got, ok := BestDiskOffer([]ResourceOffer{full.Offer(1), residual.Offer(1), roomy.Offer(1)})
	if !ok || got.MachineID != "roomy" {
		t.Fatalf("got %+v ok=%v", got, ok)
	}
}

func TestCrashReleasesReservation(t *testing.T) {
	m := NewMachine("m1", 10)
	if err := m.ReserveIncoming(7); err != nil {
		t.Fatal(err)
	}
	if err := m.ReleaseReservation(7); err != nil {
		t.Fatal(err)
	}
	if m.Counters().PhysicalLoad() != 0 {
		t.Fatal("reservation leaked")
	}
	if err := m.AdmitInsert(10); err != nil {
		t.Fatal(err)
	}
}
