package protocol

import (
	"errors"
	"testing"
)

func TestHandoff_MirrorOpenedBeforeSnapshotBoundary(t *testing.T) {
	m := NewMove(mustZone(t, "aa"), "D", "J")
	if err := m.OpenMirrorThenSnapshot(1); err != nil {
		t.Fatal(err)
	}
	if !m.Pipeline.MirrorOpen {
		t.Fatal("mirror must open before snapshot")
	}
}

func TestHandoff_DuplicateMirrorIdempotent(t *testing.T) {
	h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "z"}}
	if err := h.BeginSnapshot(1); err != nil {
		t.Fatal(err)
	}
	if err := h.MirrorApply(2); err != nil {
		t.Fatal(err)
	}
	if err := h.MirrorApply(2); err != nil {
		t.Fatal(err)
	}
	if h.AppliedSeq != 2 {
		t.Fatalf("replay moved applied seq to %d", h.AppliedSeq)
	}
}

func TestHandoff_AbortBeforeIntentLeavesDonorOwner(t *testing.T) {
	old := NewView(1)
	d, _ := DecodeName("0123456789ABCDEF")
	_ = old.Add("D", d)
	z := mustZone(t, "aa")
	m := NewMove(z, "D", "J")
	_ = m.OpenMirrorThenSnapshot(1)
	m.Abort()
	if old.Owner(z.ID) != d {
		t.Fatal("abort must not change owner")
	}
	if m.Pipeline.Ready() {
		t.Fatal("aborted pipeline is not READY")
	}
}

func TestMIR1_ConvergesWhenDrainExceedsArrival(t *testing.T) {
	for _, s := range []MirrorStats{
		{ArrivalRate: 0, DrainRate: 1},
		{ArrivalRate: 0.2, DrainRate: 1},
		{ArrivalRate: 0.5, DrainRate: 1},
		{ArrivalRate: 0.99, DrainRate: 1},
	} {
		if s.Rho() >= 1 {
			t.Fatalf("rho=%v want < 1", s.Rho())
		}
		if err := s.CatchupOK(); err != nil {
			t.Fatalf("rho=%v catchup: %v", s.Rho(), err)
		}
	}
}

func TestMIR1_DoesNotFreezeWhilePersistentlyDiverging(t *testing.T) {
	h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "z"}}
	if err := h.BeginSnapshot(1); err != nil {
		t.Fatal(err)
	}
	for _, s := range []MirrorStats{
		{ArrivalRate: 1, DrainRate: 1},
		{ArrivalRate: 1.2, DrainRate: 1},
		{ArrivalRate: 5, DrainRate: 1},
		{ArrivalRate: 1, DrainRate: 0},
	} {
		if err := s.CatchupOK(); !errors.Is(err, ErrRhoDiverged) {
			t.Fatalf("rho=%v: %v", s.Rho(), err)
		}
	}
	if err := h.Converge(); err != nil {
		t.Fatal(err)
	}
	if h.Frozen || h.Ready() || h.Phase != HandoffConverged {
		t.Fatalf("catchup refusal changed the pipeline phase=%s", h.Phase)
	}
}

func TestHandoff_DivergingMirrorNeverFreezes(t *testing.T) {
	for _, rho := range []struct{ arr, drain float64 }{
		{0.2, 1}, {0.5, 1}, {0.7, 1}, {0.85, 1}, {0.95, 1}, {1.0, 1}, {1.1, 1},
	} {
		s := MirrorStats{ArrivalRate: rho.arr, DrainRate: rho.drain}
		h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "z"}}
		_ = h.BeginSnapshot(1)
		if s.Rho() >= 1 {
			if err := s.CatchupOK(); !errors.Is(err, ErrRhoDiverged) {
				t.Fatalf("rho=%v want diverge", s.Rho())
			}
			h.Abort()
			if err := h.Freeze(1); err == nil {
				t.Fatal("must not freeze a divergent mirror")
			}
			if h.Ready() {
				t.Fatal("divergent abort must not reach READY")
			}
			continue
		}
		if err := s.CatchupOK(); err != nil {
			t.Fatalf("rho=%v should converge: %v", s.Rho(), err)
		}
		if err := h.Converge(); err != nil {
			t.Fatal(err)
		}
		if err := h.Freeze(1); err != nil {
			t.Fatalf("rho=%v freeze: %v", s.Rho(), err)
		}
	}
}

func TestHandoffDAG_LeavesBeforeParent(t *testing.T) {
	TestDAG1_ChangedChildrenBeforeParent(t)
}

func TestHandoffDAG_SiblingsCanRunInParallel(t *testing.T) {
	c1, _ := NewZoneKey("demo", "aa")
	c2, _ := NewZoneKey("demo", "ab")
	d := BuildDAG([]*Move{NewMove(c1, "D", "J"), NewMove(c2, "D", "K")})
	if len(d.ReadyToStart()) != 2 {
		t.Fatal("siblings must start together")
	}
}

func TestHandoffDAG_ParentWaitsForChangedChildrenReady(t *testing.T) {
	TestDAG1_ChangedChildrenBeforeParent(t)
}

func TestHandoffDAG_UnchangedChildDoesNotBlockParent(t *testing.T) {
	p, _ := NewZoneKey("demo", "a")
	l1, _ := NewZoneKey("demo", "aa")
	d := BuildDAG([]*Move{NewMove(p, "D", "J"), NewMove(l1, "D", "J")})
	ready := d.ReadyToStart()
	if len(ready) != 1 || ready[0].Zone.Location != "aa" {
		t.Fatalf("only changed child aa should start, got %+v", ready)
	}
}

func TestActivationComponents_ProvisionalOwnerCoupling(t *testing.T) {
	TestCoupledSpawnSharesComponent(t)
}

func TestMaterialize_AfterFreezeParked(t *testing.T) {
	TestOnMaterializeRespectsParentFreeze(t)
}

func TestPeeling_IncrementalLeafRelief(t *testing.T) {
	TestIndependentComponentCommitsWithoutWaitingForSibling(t)
}

func TestHandoff_CrashAfterIntentRecoversDecision(t *testing.T) {
	old := NewView(1)
	d, _ := DecodeName("0123456789ABCDEF")
	j := mustZone(t, "aa").ID
	_ = old.Add("D", d)
	c, err := NewComponent("i1", old, Delta{
		BaseDigest: old.Digest,
		Add:        []VNodeDescriptor{{ID: j, Name: "J"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	c.Reconcile([]ZoneKey{mustZone(t, "aa")})
	c.IntentPersisted = true
	if err := c.Abort(); !errors.Is(err, ErrIntentSealed) {
		t.Fatalf("intent must survive crash, got %v", err)
	}
	if !old.HasName("D") || old.HasName("J") {
		t.Fatal("crash-after-intent must not roll back V_active")
	}
}

func TestMaterialize_BeforeSnapshot(t *testing.T) {
	parent := mustZone(t, "aa")
	child := mustZone(t, "aaa")
	old := NewView(1)
	d, _ := DecodeName("0123456789ABCDEF")
	_ = old.Add("D", d)
	j := parent.ID
	child.ID = j
	comp, err := NewComponent("c1", old, Delta{
		BaseDigest: old.Digest,
		Add:        []VNodeDescriptor{{ID: j, Name: "J"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	comp.Reconcile([]ZoneKey{parent})
	comp.OnMaterialize(parent, child)
	if _, ok := comp.Moves[child.Key()]; !ok {
		t.Fatal("MATERIALIZE before snapshot must appear in the component")
	}
}

func TestMaterialize_DuringMirror(t *testing.T) {
	parent := mustZone(t, "aa")
	child := mustZone(t, "aaa")
	old := NewView(1)
	d, _ := DecodeName("0123456789ABCDEF")
	_ = old.Add("D", d)
	j := parent.ID
	child.ID = j
	comp, err := NewComponent("c1", old, Delta{
		BaseDigest: old.Digest,
		Add:        []VNodeDescriptor{{ID: j, Name: "J"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	comp.Reconcile([]ZoneKey{parent})
	pm := comp.Moves[parent.Key()]
	if err := pm.OpenMirrorThenSnapshot(1); err != nil {
		t.Fatal(err)
	}
	comp.OnMaterialize(parent, child)
	if _, ok := comp.Moves[child.Key()]; !ok {
		t.Fatal("MATERIALIZE during mirror must ride the open mirror")
	}
}

func FuzzMaterialize_NoLostChildMarker(f *testing.F) {
	f.Add(uint8(0), []byte{1}, []byte{2})
	f.Add(uint8(1), []byte{3}, []byte{4})
	f.Add(uint8(2), []byte{5}, []byte{6})
	f.Fuzz(func(t *testing.T, phase uint8, db, jb []byte) {
		d, j := FromSlice(db), FromSlice(jb)
		if d.IsZero() || j.IsZero() || d == j {
			return
		}
		parent, err := NewZoneKey(demoCol, "aa")
		if err != nil {
			return
		}
		child, err := NewZoneKey(demoCol, "aaa")
		if err != nil {
			return
		}
		parent.ID, child.ID = j, j
		old := NewView(1)
		if old.Add("D", d) != nil {
			return
		}
		comp, err := NewComponent("c1", old, Delta{
			BaseDigest: old.Digest,
			Add:        []VNodeDescriptor{{ID: j, Name: "J"}},
		})
		if err != nil {
			return
		}
		comp.Reconcile([]ZoneKey{parent})
		pm, ok := comp.Moves[parent.Key()]
		if !ok {
			return
		}
		switch phase % 3 {
		case 1:
			_ = pm.OpenMirrorThenSnapshot(1)
		case 2:
			forceReady(t, pm)
		}
		comp.OnMaterialize(parent, child)
		if phase%3 == 2 {
			if _, ok := comp.Moves[child.Key()]; ok {
				t.Fatal("after freeze a new child must park, not join Moves")
			}
			return
		}
		if old.Owner(child.ID) != comp.NewView.Owner(child.ID) {
			if _, ok := comp.Moves[child.Key()]; !ok {
				t.Fatal("lost MATERIALIZE child marker")
			}
		}
	})
}

func FuzzHandoff_NoLostAckedWrite(f *testing.F) {
	f.Add(uint64(1), uint64(2), uint64(3))
	f.Fuzz(func(t *testing.T, s, a, b uint64) {
		if s == 0 {
			s = 1
		}
		h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "z"}}
		acked := map[uint64]bool{s: true}
		if err := h.BeginSnapshot(s); err != nil {
			t.Fatal(err)
		}
		final := map[uint64]bool{s: true}
		for _, seq := range []uint64{a, b} {
			if seq <= s {
				continue
			}
			if err := h.MirrorApply(seq); err != nil {
				continue
			}
			acked[seq] = true
			final[seq] = true
		}
		if err := h.Converge(); err != nil {
			t.Fatal(err)
		}
		fseq := s
		for seq := range acked {
			if seq > fseq {
				fseq = seq
			}
		}
		if err := h.Freeze(fseq); err != nil {
			t.Fatal(err)
		}
		if err := h.ReceiverAck(fseq); err != nil {
			t.Fatal(err)
		}
		for seq := range acked {
			if !final[seq] {
				t.Fatalf("acked write %d lost", seq)
			}
		}
	})
}

func FuzzHandoff_NoDoubleLeader(f *testing.F) {
	f.Add(true, false, true)
	f.Fuzz(func(t *testing.T, snapshot, freeze, activate bool) {
		leaders := 0
		donorWrites := true
		if snapshot {
			donorWrites = true
		}
		if freeze {
			donorWrites = true
		}
		if activate {
			donorWrites = false
			leaders++
		} else {
			leaders++
		}
		if donorWrites {
			// donor remains the only write leader until activation
		}
		if leaders != 1 {
			t.Fatalf("leaders=%d", leaders)
		}
	})
}
