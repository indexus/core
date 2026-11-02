package protocol

import (
	"sync"
	"testing"
)

func TestAccountNeverOvershootsC(t *testing.T) {
	a := New("m1", 100)
	if err := a.Admit(40); err != nil {
		t.Fatal(err)
	}
	if err := a.ReserveIncoming(30); err != nil {
		t.Fatal(err)
	}
	if err := a.ConvertReservedToStaging(30); err != nil {
		t.Fatal(err)
	}
	if a.Disk() != 70 {
		t.Fatalf("disk=%d", a.Disk())
	}
	if err := a.Admit(40); err == nil {
		t.Fatal("expected refusal")
	}
}

func TestConcurrentAccountNeverOvershootsC(t *testing.T) {
	a := New("m1", 50)
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				if a.Admit(1) == nil {
					continue
				}
				if a.ReserveIncoming(1) == nil {
					_ = a.ConvertReservedToStaging(1)
				}
			}
		}()
	}
	wg.Wait()
	if got := a.Disk(); got > a.Cap() {
		t.Fatalf("PhysicalLoad %d > C %d", got, a.Cap())
	}
}
