package modelcheck

import (
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/testkit"
)

func TestModel_ExhaustiveHandoffInterleavings(t *testing.T) {
	testkit.RequireLong(t)
	seen := map[[32]byte]struct{}{}
	n, err := Explore(NewWorld(), 0, seen, nil)
	if err != nil {
		t.Fatal(err)
	}
	if n < 10 || len(seen) < 10 {
		t.Fatalf("explored too little n=%d states=%d", n, len(seen))
	}
}

func TestModel_AckedWriteSurvivesCrash(t *testing.T) {
	w := NewWorld()
	if err := w.Apply(ActWrite); err != nil {
		t.Fatal(err)
	}
	if err := w.Apply(ActReserve); err != nil {
		t.Fatal(err)
	}
	if err := w.Apply(ActCrashDonor); err != nil {
		t.Fatal(err)
	}
	if err := w.Apply(ActRestart); err != nil {
		t.Fatal(err)
	}
	if err := w.Invariants(); err != nil {
		t.Fatal(err)
	}
	if len(w.Durable.Acked) == 0 {
		t.Fatal("acked write missing from durable journal")
	}
}

func TestREC1_CrashBeforeIntentKeepsOldTopology(t *testing.T) {
	w := NewWorld()
	for _, a := range []Action{ActReserve, ActSnapshot, ActMirror, ActFreeze, ActAckF} {
		if err := w.Apply(a); err != nil {
			t.Fatalf("%s: %v", a, err)
		}
	}
	if w.Durable.Intent != nil || w.Durable.Status != protocol.IntentNone {
		t.Fatal("intent was durable before the crash")
	}
	if err := w.Apply(ActCrashDonor); err != nil {
		t.Fatal(err)
	}
	if err := w.Apply(ActRestart); err != nil {
		t.Fatal(err)
	}
	view := w.Store.Current()
	if view.HasName("J") {
		t.Fatal("crash before intent published the join")
	}
	if protocol.RoleFromView(view, w.Zones[0], w.Donor) != protocol.RoleActiveOwner {
		t.Fatal("donor lost ownership")
	}
	if err := w.Apply(ActAbort); err != nil {
		t.Fatalf("operation was not abortable: %v", err)
	}
}

func TestModel_CASThenCrashTopologyWins(t *testing.T) {
	w := NewWorld()
	for _, a := range []Action{ActReserve, ActSnapshot, ActMirror, ActFreeze, ActAckF, ActPersistIntent, ActCAS} {
		if err := w.Apply(a); err != nil {
			t.Fatalf("%s: %v", a, err)
		}
		if err := w.Invariants(); err != nil {
			t.Fatalf("%s: %v", a, err)
		}
	}
	w.VolatileThinksDonorOwner = true
	if err := w.Apply(ActCrashDonor); err != nil {
		t.Fatal(err)
	}
	if err := w.Apply(ActRestart); err != nil {
		t.Fatal(err)
	}
	if err := w.Invariants(); err != nil {
		t.Fatal(err)
	}
	if protocol.RoleFromView(w.Store.Current(), w.Zones[0], w.Donor) == protocol.RoleActiveOwner {
		t.Fatal("recovery trusted volatile donor memory")
	}
	if !w.Store.Current().HasName("J") {
		t.Fatal("persisted topology lost the join")
	}
}

func TestRecovery_CrashAtEveryDurabilityBoundary(t *testing.T) {
	steps := []Action{
		ActReserve, ActSnapshot, ActMirror, ActFreeze, ActAckF,
		ActPersistIntent, ActCAS, ActPromote, ActDemoteDonor, ActDrop,
	}
	for point := 0; point < len(steps)*2; point++ {
		w := NewWorld()
		idx := point / 2
		before := point%2 == 0
		for i, a := range steps {
			if before && i == idx {
				_ = w.Apply(ActCrashDonor)
				if err := w.Apply(ActRestart); err != nil {
					t.Fatalf("crash before %s: %v", a, err)
				}
				assertRecovery(t, w, a, true)
				break
			}
			if err := w.Apply(a); err != nil {
				t.Fatalf("apply %s: %v", a, err)
			}
			if err := w.Invariants(); err != nil {
				t.Fatalf("inv %s: %v", a, err)
			}
			if !before && i == idx {
				_ = w.Apply(ActCrashDonor)
				if err := w.Apply(ActRestart); err != nil {
					t.Fatalf("crash after %s: %v", a, err)
				}
				assertRecovery(t, w, a, false)
				break
			}
		}
	}
}

func FuzzRecovery_CrashAtEveryDurabilityBoundary(f *testing.F) {
	f.Add(0)
	f.Add(7)
	f.Add(12)
	f.Fuzz(func(t *testing.T, crashPoint int) {
		if crashPoint < 0 {
			crashPoint = -crashPoint
		}
		steps := []Action{
			ActReserve, ActSnapshot, ActMirror, ActFreeze, ActAckF,
			ActPersistIntent, ActCAS, ActPromote, ActDemoteDonor, ActDrop,
		}
		idx := crashPoint % (len(steps) * 2)
		w := NewWorld()
		_ = w.Apply(ActWrite)
		before := idx%2 == 0
		step := idx / 2
		for i, a := range steps {
			if before && i == step {
				_ = w.Apply(ActCrashDonor)
				if err := w.Apply(ActRestart); err != nil {
					t.Fatal(err)
				}
				if err := w.Invariants(); err != nil {
					t.Fatal(err)
				}
				return
			}
			if err := w.Apply(a); err != nil {
				return
			}
			if !before && i == step {
				_ = w.Apply(ActCrashDonor)
				if err := w.Apply(ActRestart); err != nil {
					t.Fatal(err)
				}
				if err := w.Invariants(); err != nil {
					t.Fatal(err)
				}
				return
			}
		}
	})
}

func assertRecovery(t *testing.T, w *World, at Action, before bool) {
	t.Helper()
	if err := w.Invariants(); err != nil {
		t.Fatal(err)
	}
	view := w.Store.Current()
	switch {
	case at == ActPersistIntent && !before, at == ActCAS, at == ActPromote, at == ActDemoteDonor, at == ActDrop:
		if at == ActPersistIntent && !before {
			if w.Durable.Status != protocol.IntentCommitted && w.Durable.Status != protocol.IntentPending {
				t.Fatalf("intent after persist: %s", w.Durable.Status)
			}
		}
		if at == ActCAS && !before || at == ActPromote || at == ActDemoteDonor || at == ActDrop {
			if protocol.RoleFromView(view, w.Zones[0], w.Donor) == protocol.RoleActiveOwner && view.HasName("J") {
				t.Fatal("donor still owner after committed topology")
			}
		}
	default:
		if view.HasName("J") {
			t.Fatal("join appeared before durable intent/CAS")
		}
		if protocol.RoleFromView(view, w.Zones[0], w.Donor) != protocol.RoleActiveOwner {
			t.Fatal("donor must remain owner before CAS")
		}
	}
}

func TestLiveness_QuiesceNoLeaks(t *testing.T) {
	w := NewWorld()
	for _, a := range []Action{ActReserve, ActSnapshot, ActMirror, ActFreeze, ActAckF, ActPersistIntent, ActCAS, ActPromote, ActDemoteDonor, ActDrop, ActParkReplay} {
		_ = w.Apply(a)
	}
	if err := w.Invariants(); err != nil {
		t.Fatal(err)
	}
	if w.M2.Reserved != 0 || w.M1.Residual != 0 {
		t.Fatalf("leaks reserved=%d residual=%d", w.M2.Reserved, w.M1.Residual)
	}
	if w.Frozen {
		t.Fatal("freeze leak")
	}
	if w.Durable.Status == protocol.IntentPending {
		t.Fatal("intent stuck pending")
	}
}

func TestChaos_OracleEachStep(t *testing.T) {
	seeds, steps := 4, 40
	if testkit.Long() {
		seeds, steps = 32, 200
	}
	rng := uint64(0x9e3779b97f4a7c15)
	next := func() uint64 {
		rng += 0x9e3779b97f4a7c15
		return rng
	}
	for seed := 0; seed < seeds; seed++ {
		w := NewWorld()
		for i := 0; i < steps; i++ {
			en := w.Enabled()
			if len(en) == 0 {
				break
			}
			a := en[int(next()%uint64(len(en)))]
			_ = w.Apply(a)
			if err := w.Invariants(); err != nil {
				t.Fatalf("seed %d step %d %s: %v", seed, i, a, err)
			}
			if w.ForwardHops > protocol.MaxForwardHops {
				t.Fatal("forward loop")
			}
		}
		quiesce(w)
		if w.M2.Reserved != 0 {
			t.Fatalf("seed %d reservation leak %d", seed, w.M2.Reserved)
		}
		if w.Durable.Status == protocol.IntentPending {
			t.Fatalf("seed %d intent pending", seed)
		}
	}
}

func quiesce(w *World) {
	for i := 0; i < 16; i++ {
		switch w.Phase {
		case PhaseIdle:
			return
		case PhaseAborted:
			_ = w.Apply(ActAbort)
			return
		case PhaseReserved, PhaseSnapshot, PhaseMirroring:
			_ = w.Apply(ActAbort)
		case PhaseFrozen:
			_ = w.Apply(ActAckF)
		case PhaseAckedF:
			_ = w.Apply(ActPersistIntent)
		case PhaseIntentPending:
			_ = w.Apply(ActCAS)
		case PhaseCommitted:
			_ = w.Apply(ActPromote)
			_ = w.Apply(ActDemoteDonor)
		case PhasePromoted:
			_ = w.Apply(ActDrop)
			_ = w.Apply(ActParkReplay)
			return
		default:
			return
		}
	}
}

func TestSoak_LongChaos(t *testing.T) {
	testkit.RequireSoak(t)
	deadline := time.Now().Add(30 * time.Minute)
	w := NewWorld()
	n := 0
	rng := uint64(time.Now().UnixNano())
	for time.Now().Before(deadline) {
		en := w.Enabled()
		if len(en) == 0 {
			w = NewWorld()
			continue
		}
		rng = rng*0x5851f42d4c957f2d + 1
		_ = w.Apply(en[int(rng%uint64(len(en)))])
		n++
		if n%10000 == 0 {
			if err := w.Invariants(); err != nil {
				t.Fatal(err)
			}
			if w.Phase == PhasePromoted || w.Phase == PhaseAborted || w.Phase == PhaseIdle {
				quiesce(w)
				if w.M2.Reserved != 0 {
					t.Fatalf("reservation leak after %d ops", n)
				}
				w = NewWorld()
			}
		}
	}
}
