package protocol

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestCapacity_TwoGoroutinesOneReservation(t *testing.T) {
	a := New("m", 100)
	if err := a.Admit(70); err != nil {
		t.Fatal(err)
	}
	var ok atomic.Int64
	var wg sync.WaitGroup
	wg.Add(2)
	for i := 0; i < 2; i++ {
		go func() {
			defer wg.Done()
			if err := a.ReserveIncoming(20); err == nil {
				ok.Add(1)
			}
		}()
	}
	wg.Wait()
	if ok.Load() != 1 {
		t.Fatalf("winners=%d want 1", ok.Load())
	}
	if a.Disk() > a.Cap() {
		t.Fatalf("load %d > C", a.Disk())
	}
}

func FuzzCapacity_ConcurrentReservations(f *testing.F) {
	f.Add(int64(100), int64(10), 8)
	f.Fuzz(func(t *testing.T, capn, chunk int64, n int) {
		if capn < 1 {
			capn = 1
		}
		if capn > 10_000 {
			capn = 10_000
		}
		if chunk < 1 {
			chunk = 1
		}
		if n < 2 {
			n = 2
		}
		if n > 32 {
			n = 32
		}
		a := New("m", capn)
		var wg sync.WaitGroup
		wg.Add(n)
		for i := 0; i < n; i++ {
			go func() {
				defer wg.Done()
				_ = a.ReserveIncoming(chunk)
			}()
		}
		wg.Wait()
		u := a.Usage()
		if u.Owned+u.Residual+u.Staging+u.ReservedIncoming > capn {
			t.Fatalf("ledger %d > C %d", u.PhysicalLoad(), capn)
		}
	})
}

func TestCapacity_ConcurrentHandoffsNeverExceedC(t *testing.T) {
	for n := 2; n <= 32; n *= 2 {
		a := New("m", 100)
		var wg sync.WaitGroup
		wg.Add(n)
		for i := 0; i < n; i++ {
			go func() {
				defer wg.Done()
				_ = a.ReserveIncoming(10)
			}()
		}
		wg.Wait()
		if a.Disk() > a.Cap() {
			t.Fatalf("n=%d load %d > C", n, a.Disk())
		}
	}
}
