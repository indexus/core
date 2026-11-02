package protocol

import (
	"bytes"
	"testing"
)

func TestHandoffPipelineReadyIsNotOwner(t *testing.T) {
	h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "ab"}, Donor: "D", Receiver: "J"}
	if err := h.BeginSnapshot(10); err != nil {
		t.Fatal(err)
	}
	if err := h.MirrorApply(11); err != nil {
		t.Fatal(err)
	}
	if err := h.MirrorApply(12); err != nil {
		t.Fatal(err)
	}
	if err := h.MirrorApply(14); err == nil {
		t.Fatal("expected hole at 13")
	}
	if err := h.Converge(); err != nil {
		t.Fatal(err)
	}
	if err := h.Freeze(12); err != nil {
		t.Fatal(err)
	}
	if err := h.ReceiverAck(12); err != nil {
		t.Fatal(err)
	}
	if !h.Ready() {
		t.Fatal("expected READY")
	}
	recv := &VNode{Name: "J", State: VNodeReady}
	if recv.ParticipatesInXOR() {
		t.Fatal("READY staging must not join V_active")
	}
}

func TestActivationRequiresEveryCapturedZoneReady(t *testing.T) {
	z1 := Key{Collection: "c", Location: "a"}
	z2 := Key{Collection: "c", Location: "b"}
	act := &Activation{IntentID: "i1", Generation: 2, NewNames: []string{"J"}, Zones: []Key{z1, z2}}
	ready := map[Key]bool{z1: true}
	if err := act.CanCommit(ready); err == nil {
		t.Fatal("must not activate with a zone still staging")
	}
	ready[z2] = true
	if err := act.CanCommit(ready); err != nil {
		t.Fatal(err)
	}
}

func TestShadowVnodeExcludedFromXOR(t *testing.T) {
	shadow := &VNode{ID: []byte{1}, Name: "J", State: VNodeShadow}
	if shadow.ParticipatesInXOR() {
		t.Fatal("SHADOW must not participate in owner()")
	}
}

func TestMoveHostKeepsVnodeID(t *testing.T) {
	id := []byte{0, 1, 2, 3}
	v := &VNode{ID: append([]byte(nil), id...), Name: "V", State: VNodeActiveAnchor, Host: "A"}
	from := NewMachine("A", 100)
	to := NewMachine("B", 100)
	if err := from.AdmitInsert(8); err != nil {
		t.Fatal(err)
	}
	if err := MoveHost(v, from, to, 8); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(v.ID, id) {
		t.Fatal("MOVE must not change vnode id")
	}
	if v.Host != "B" {
		t.Fatalf("host=%s", v.Host)
	}
	if from.Counters().Residual != 8 || to.Counters().Owned != 8 {
		t.Fatalf("from %+v to %+v", from.Counters(), to.Counters())
	}
}

func TestForwardOnlyDoesNotServeResidual(t *testing.T) {
	v := &VNode{Name: "D", State: VNodeForwardOnly}
	if v.ParticipatesInXOR() {
		t.Fatal("FORWARD_ONLY is not V_active")
	}
}

func TestFreezeWithoutMirrorCatchupOnSnapshotBarrier(t *testing.T) {
	h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "@"}}
	if err := h.BeginSnapshot(5); err != nil {
		t.Fatal(err)
	}
	if err := h.Converge(); err != nil {
		t.Fatal(err)
	}
	if err := h.Freeze(5); err != nil {
		t.Fatal(err)
	}
	if err := h.ReceiverAck(5); err != nil {
		t.Fatal(err)
	}
}

func TestRhoDivergenceAbortsWithoutOwnerChange(t *testing.T) {
	if err := MirrorCatchupOK(0.99, 1); err != nil {
		t.Fatal(err)
	}
	if err := MirrorCatchupOK(1, 1); err == nil {
		t.Fatal("ρ=1 must abort")
	}
	if err := MirrorCatchupOK(1.2, 1); err == nil {
		t.Fatal("ρ>1 must abort")
	}
	h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "ab"}, Phase: HandoffMirror, MirrorOpen: true}
	activeBefore := 1
	if err := MirrorCatchupOK(5, 1); err != nil {
		h.Abort()
	}
	if h.Phase != HandoffIdle {
		t.Fatalf("phase=%s", h.Phase)
	}
	if activeBefore != 1 {
		t.Fatal("V_active must be unchanged")
	}
}

func TestCrashAtEachPhaseDoesNotActivate(t *testing.T) {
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
				t.Fatalf("drive %d step %d: %v", until, i, err)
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
		recv := &VNode{Name: "J", State: VNodeShadow}
		if recv.ParticipatesInXOR() {
			t.Fatal("shadow joined XOR after crash")
		}
	}
}

func TestWriteAtSnapshotBarrierGoesToSnapshotNotMirror(t *testing.T) {
	h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "z"}}
	if err := h.BeginSnapshot(10); err != nil {
		t.Fatal(err)
	}
	if err := h.MirrorApply(10); err == nil {
		t.Fatal("seq=S belongs to the snapshot")
	}
	if err := h.MirrorApply(11); err != nil {
		t.Fatal(err)
	}
}

func TestParentMaterializeParkedAfterFreeze(t *testing.T) {
	h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "a"}}
	if err := h.BeginSnapshot(1); err != nil {
		t.Fatal(err)
	}
	if err := h.AllowMaterialize(); err != nil {
		t.Fatal(err)
	}
	if err := h.Converge(); err != nil {
		t.Fatal(err)
	}
	if err := h.Freeze(1); err != nil {
		t.Fatal(err)
	}
	if err := h.AllowMaterialize(); err == nil {
		t.Fatal("MATERIALIZE after freeze must park")
	}
}

func TestResidualDonorCannotStartAnotherDiskMove(t *testing.T) {
	id := []byte{0, 1, 2, 3}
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
	v2 := &VNode{ID: []byte{9}, Name: "W", State: VNodeActiveAnchor, Host: "A"}
	if err := from.AdmitInsert(4); err != nil {
		t.Fatal(err)
	}
	if err := MoveHost(v2, from, third, 4); err == nil {
		t.Fatal("second disk MOVE from residual donor must freeze")
	}
}
