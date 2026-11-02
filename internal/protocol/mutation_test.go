package protocol

import "testing"

func TestMUT1_SnapshotAndMirrorCoverThroughF(t *testing.T) {
	const snapshot, freeze = uint64(3), uint64(6)
	h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "z"}}
	if err := h.BeginSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	if err := h.MirrorApply(snapshot); err == nil {
		t.Fatal("seq inside the snapshot was mirrored")
	}
	accepted := map[uint64]int{}
	for seq := snapshot + 1; seq <= freeze; seq++ {
		if err := h.MirrorApply(seq); err != nil {
			t.Fatal(err)
		}
		accepted[seq]++
		if err := h.MirrorApply(seq); err != nil {
			t.Fatal(err)
		}
		if h.AppliedSeq != seq {
			t.Fatalf("replay moved applied to %d", h.AppliedSeq)
		}
	}
	if err := h.Converge(); err != nil {
		t.Fatal(err)
	}
	if err := h.Freeze(freeze); err != nil {
		t.Fatal(err)
	}
	if err := h.ReceiverAck(freeze); err != nil {
		t.Fatal(err)
	}
	if h.SnapshotSeq != snapshot || h.AppliedSeq != freeze || h.FreezeSeq != freeze || !h.Ready() {
		t.Fatalf("boundary S=%d applied=%d F=%d ready=%v", h.SnapshotSeq, h.AppliedSeq, h.FreezeSeq, h.Ready())
	}
	if err := h.MirrorApply(snapshot); err == nil {
		t.Fatal("snapshot seq was accepted into the mirror")
	}
	for seq := snapshot + 1; seq <= freeze; seq++ {
		if accepted[seq] != 1 {
			t.Fatalf("seq %d recorded %d times, want one mirror apply", seq, accepted[seq])
		}
	}
}

func TestMUT1_HoleBeforeFreezeRefused(t *testing.T) {
	h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "z"}}
	if err := h.BeginSnapshot(3); err != nil {
		t.Fatal(err)
	}
	if err := h.MirrorApply(4); err != nil {
		t.Fatal(err)
	}
	if err := h.MirrorApply(6); err == nil {
		t.Fatal("mirror accepted a hole")
	}
	if err := h.Converge(); err != nil {
		t.Fatal(err)
	}
	if err := h.Freeze(6); err == nil {
		t.Fatal("freeze accepted F beyond applied seq")
	}
	if h.Phase == HandoffFrozen || h.Phase == HandoffReady || h.AppliedSeq != 4 {
		t.Fatalf("hole moved the pipeline phase=%s applied=%d", h.Phase, h.AppliedSeq)
	}
}

func TestMUT1_EmptyMirrorWhenFreezeEqualsSnapshot(t *testing.T) {
	h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "z"}}
	if err := h.BeginSnapshot(4); err != nil {
		t.Fatal(err)
	}
	if err := h.Converge(); err != nil {
		t.Fatal(err)
	}
	if err := h.Freeze(4); err != nil {
		t.Fatal(err)
	}
	if err := h.ReceiverAck(4); err != nil {
		t.Fatal(err)
	}
	if h.SnapshotSeq != 4 || h.FreezeSeq != 4 || h.AppliedSeq != 0 || !h.Ready() {
		t.Fatalf("empty mirror S=%d applied=%d F=%d ready=%v", h.SnapshotSeq, h.AppliedSeq, h.FreezeSeq, h.Ready())
	}
	if err := h.MirrorApply(4); err == nil {
		t.Fatal("empty mirror accepted the snapshot seq")
	}
	if err := h.MirrorApply(5); err == nil {
		t.Fatal("seq after F was applied")
	}
}

func TestMUT2_ReplaySameSeqIsIdempotent(t *testing.T) {
	h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "z"}}
	if err := h.BeginSnapshot(1); err != nil {
		t.Fatal(err)
	}
	if err := h.MirrorApply(2); err != nil {
		t.Fatal(err)
	}
	applied, phase := h.AppliedSeq, h.Phase
	if err := h.MirrorApply(2); err != nil {
		t.Fatal(err)
	}
	if h.AppliedSeq != applied || h.Phase != phase {
		t.Fatalf("replay changed applied=%d phase=%s", h.AppliedSeq, h.Phase)
	}
	if err := h.MirrorApply(3); err != nil {
		t.Fatal(err)
	}
	if err := h.Converge(); err != nil || h.Freeze(3) != nil || h.ReceiverAck(3) != nil {
		t.Fatal("cutover after replay")
	}
	if err := h.MirrorApply(2); err != nil || h.MirrorApply(3) != nil {
		t.Fatal("replay after CUTOVER_READY")
	}
	if h.AppliedSeq != 3 || !h.Ready() {
		t.Fatalf("replay after ready applied=%d ready=%v", h.AppliedSeq, h.Ready())
	}
}

func TestMUT2_ReplayDoesNotFillAHole(t *testing.T) {
	h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "z"}}
	if err := h.BeginSnapshot(1); err != nil {
		t.Fatal(err)
	}
	if err := h.MirrorApply(2); err != nil || h.MirrorApply(2) != nil {
		t.Fatal("replay")
	}
	if err := h.MirrorApply(4); err == nil {
		t.Fatal("replay of seq 2 filled the hole at 3")
	}
	if h.AppliedSeq != 2 {
		t.Fatalf("applied=%d", h.AppliedSeq)
	}
}
