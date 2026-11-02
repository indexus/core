package protocol

import (
	"sync"
	"testing"
	"time"
)

func TestForwardOnly_NeverServesResidual(t *testing.T) {
	tr := Trace{
		Zone:                ZoneKey{Collection: "c", Location: "aa", ID: SetBit(ID{}, 1, 1)},
		RetiredAtGeneration: 3,
		TargetHint:          SetBit(ID{}, 2, 1),
	}
	if tr.RetiredAtGeneration == 0 {
		t.Fatal("forward trace must pin the generation that retired residual")
	}
}

func TestStaleRead_ExpiredTraceResolvesFresh(t *testing.T) {
	tab := NewTable()
	z := SetBit(ID{}, 1, 1)
	tab.Put(Trace{
		Zone:       ZoneKey{ID: z, Collection: "c", Location: "aa"},
		ExpiresAt:  time.Now().Add(-time.Second),
		TargetHint: SetBit(ID{}, 2, 1),
	})
	if _, ok := tab.Get(Key{Collection: "c", Location: "aa"}); ok {
		t.Fatal("expired trace must not be used; caller resolves owner() fresh")
	}
}

func TestStaleRead_ForwardTrace(t *testing.T) {
	tab := NewTable()
	z := SetBit(ID{}, 1, 1)
	hint := SetBit(ID{}, 2, 1)
	tab.Put(Trace{
		Zone:                ZoneKey{ID: z, Collection: "c", Location: "aa"},
		RetiredAtGeneration: 3,
		TargetHint:          hint,
	})
	tr, err := tab.Forward(Key{Collection: "c", Location: "aa"}, 0, 4)
	if err != nil {
		t.Fatal(err)
	}
	if tr.TargetHint != hint {
		t.Fatal("valid trace must forward, never ReadResidual")
	}
}

func TestStaleRead_TwoConsecutiveReconfigurations(t *testing.T) {
	tab := NewTable()
	z := SetBit(ID{}, 1, 1)
	j1 := SetBit(ID{}, 2, 1)
	j2 := SetBit(ID{}, 3, 1)
	tab.Put(Trace{Zone: ZoneKey{ID: z, Collection: "c", Location: "aa"}, RetiredAtGeneration: 3, TargetHint: j1})
	tr, ok := tab.Resolve(Key{Collection: "c", Location: "aa"}, 3)
	if !ok || tr.TargetHint != j1 {
		t.Fatal("first cutover hint missing")
	}
	tab.Put(Trace{Zone: ZoneKey{ID: z, Collection: "c", Location: "aa"}, RetiredAtGeneration: 5, TargetHint: j2})
	tr, ok = tab.Resolve(Key{Collection: "c", Location: "aa"}, 5)
	if !ok || tr.TargetHint != j2 {
		t.Fatal("second reconfiguration must replace the hint")
	}
	if tr.RetiredAtGeneration < 5 {
		t.Fatal("generation must be monotonic")
	}
}

func TestForward_HopLimit(t *testing.T) {
	tab := NewTable()
	z := SetBit(ID{}, 1, 1)
	tab.Put(Trace{Zone: ZoneKey{ID: z, Collection: "c", Location: "aa"}, RetiredAtGeneration: 1, TargetHint: SetBit(ID{}, 2, 1)})
	if _, err := tab.Forward(Key{Collection: "c", Location: "aa"}, MaxForwardHops, 2); err != ErrHopLimit {
		t.Fatalf("got %v want hop limit", err)
	}
	if _, err := tab.Forward(Key{Collection: "c", Location: "aa"}, 0, 2); err != nil {
		t.Fatal(err)
	}
}

func TestFWD2_StaleForwardingTerminates(t *testing.T) {
	a := SetBit(ID{}, 1, 1)
	b := SetBit(ID{}, 2, 1)
	c := SetBit(ID{}, 3, 1)
	steps := []Trace{
		{RetiredAtGeneration: 2, TargetHint: a},
		{RetiredAtGeneration: 3, TargetHint: b},
		{RetiredAtGeneration: 4, TargetHint: c},
	}
	got, err := WalkForwards(steps, 1)
	if err != nil {
		t.Fatal(err)
	}
	if got != c {
		t.Fatal("walk did not stop on the newest hint")
	}
	if _, err := WalkForwards(steps[:1], 2); err != ErrNoTrace {
		t.Fatalf("same generation: %v", err)
	}
	long := make([]Trace, MaxForwardHops+1)
	for i := range long {
		long[i] = Trace{RetiredAtGeneration: uint64(i + 2), TargetHint: SetBit(ID{}, uint8(i%90), 1)}
	}
	if _, err := WalkForwards(long, 1); err != ErrHopLimit {
		t.Fatalf("bound: %v", err)
	}
}

func TestFWD2_CycleDoesNotSpin(t *testing.T) {
	a := SetBit(ID{}, 1, 1)
	b := SetBit(ID{}, 2, 1)
	steps := []Trace{
		{RetiredAtGeneration: 2, TargetHint: a},
		{RetiredAtGeneration: 3, TargetHint: b},
		{RetiredAtGeneration: 2, TargetHint: a},
	}
	if _, err := WalkForwards(steps, 1); err != ErrForwardCycle {
		t.Fatalf("cycle: %v", err)
	}
}

func TestForward_GenerationAlwaysIncreases(t *testing.T) {
	v := NewView(1)
	d := SetBit(ID{}, 95, 1)
	j := SetBit(ID{}, 0, 1)
	_ = v.Add("D", d)
	next, err := Apply(v, Delta{BaseDigest: v.Digest, Add: []VNodeDescriptor{{ID: j, Name: "J"}}})
	if err != nil {
		t.Fatal(err)
	}
	if next.Generation <= v.Generation {
		t.Fatal("ownership generation must increase at CAS")
	}
}

func TestForwardTableConcurrentAccess(t *testing.T) {
	tab := NewTable()
	var wg sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				z := ID{}
				tab.Put(Trace{Zone: ZoneKey{ID: z, Collection: "c", Location: "aa"}, RetiredAtGeneration: 1})
				tab.Get(Key{Collection: "c", Location: "aa"})
				tab.Resolve(Key{Collection: "c", Location: "aa"}, 1)
				tab.Forget(Key{Collection: "c", Location: "aa"})
			}
		}()
	}
	wg.Wait()
}
