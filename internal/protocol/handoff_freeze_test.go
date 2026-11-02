package protocol

import (
	"sync"
	"testing"
)

func FuzzFreeze_NoGap(f *testing.F) {
	f.Add(uint64(1), uint64(2), uint64(3), uint64(4))
	f.Fuzz(func(t *testing.T, a, b, c, d uint64) {
		g := NewFreezeGate()
		seqs := []uint64{a, b, c, d}
		var wg sync.WaitGroup
		wg.Add(len(seqs) + 1)
		for _, seq := range seqs {
			seq := seq
			go func() {
				defer wg.Done()
				g.Write(seq)
			}()
		}
		go func() {
			defer wg.Done()
			g.Freeze()
		}()
		wg.Wait()
		F := g.Barrier()
		for _, seq := range seqs {
			mirrored, parked := g.Fate(seq)
			if mirrored == parked {
				t.Fatalf("seq %d fate gap mirrored=%v parked=%v", seq, mirrored, parked)
			}
			if seq <= F && parked {
				t.Fatalf("seq %d ≤ F=%d parked", seq, F)
			}
			if seq > F && mirrored {
				t.Fatalf("seq %d > F=%d mirrored", seq, F)
			}
		}
	})
}
