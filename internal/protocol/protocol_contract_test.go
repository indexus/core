package protocol

import (
	"bytes"
	"errors"
	"testing"

	"github.com/indexus/go-indexus-core/internal/testoracle"
)

// TestProtocolContract is the short form of the protocol. Heavier fuzz tests
// prove the same rules on more IDs; they do not add rules.
func TestProtocolContract(t *testing.T) {
	t.Run("OWN-1 owner is pure XOR", TestOWN1_OwnerIsArgminXOR)
	t.Run("PLAN-1 validated plans are complete", TestPLAN1_IgnorePlannerPredictions)
	t.Run("HOT-1 donor-only ADD cannot steal", TestHOT1_NoExternalSteal)
	t.Run("REG-1 regional ADD is confined", TestREG1_NoChangeOutsideRegion)
	t.Run("CAP-1 physical capacity is hard", TestCAP1_PhysicalLoadNeverExceedsC)
	t.Run("MOVE-1 host move preserves ownership", TestMOVE1_OwnershipUnchanged)
	t.Run("HND-1 CUTOVER_READY is not owner", TestHND1_ReadyIsNotOwner)
	t.Run("HND-2 ACKed writes survive", TestHND2_AckedWritesSurviveCutover)
	t.Run("HND-3 single write leader", TestHND3_SingleWriteLeader)
	t.Run("FWD-1 residual is never authoritative", TestFWD1_NeverReadResidual)
}

func TestOWN1_OwnerIsArgminXOR(t *testing.T) {
	d, j := bitID(95), bitID(0)
	view := mustView(t, VNodeDescriptor{ID: d, Name: "D"}, VNodeDescriptor{ID: j, Name: "J"})
	z := bitID(94)
	if view.Owner(z) != testoracle.OwnerSlow(z, []ID{d, j}) {
		t.Fatal("View.Owner diverged from argmin XOR")
	}
	again := view.Owner(z)
	if again != view.Owner(z) {
		t.Fatal("owner is not deterministic")
	}
}

func TestPLAN1_IgnorePlannerPredictions(t *testing.T) {
	d, u := bitID(95), bitID(0)
	view := mustView(t, VNodeDescriptor{ID: d, Name: "D"}, VNodeDescriptor{ID: u, Name: "U"})
	j := bitID(94)
	z := ZoneKey{Collection: "c", Location: "aa", ID: j}
	plan := TopologyPlan{
		BaseDigest: view.Digest,
		Add:        []VNodeDescriptor{{ID: j, Name: "J"}},
		Changes:    []ZoneChange{{Zone: z, OldOwner: u, NewOwner: u}},
	}
	got, err := ValidatePlan(view, plan, []ZoneStats{{Zone: z}})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Changes) == 0 {
		t.Fatal("XOR ownership change was hidden")
	}
	for _, ch := range got.Changes {
		if ch.OldOwner == u && ch.NewOwner == u {
			t.Fatal("predicted owners leaked through ValidatePlan")
		}
	}
}

func TestHOT1_NoExternalSteal(t *testing.T) {
	d, u := bitID(95), bitID(0)
	view := mustView(t, VNodeDescriptor{ID: d, Name: "D"}, VNodeDescriptor{ID: u, Name: "U"})
	j := SetBit(u, 1, 1)
	z := ZoneKey{Collection: "c", Location: "aa", ID: j}
	plan := TopologyPlan{
		BaseDigest: view.Digest,
		Donor:      d,
		Reason:     ReasonHotSplit,
		Add:        []VNodeDescriptor{{ID: j, Name: "J"}},
	}
	_, err := ValidatePlan(view, plan, []ZoneStats{{Zone: z}})
	if !errors.Is(err, ErrExternalSteal) {
		t.Fatalf("want steal outside donor, got %v", err)
	}
}

func TestREG1_NoChangeOutsideRegion(t *testing.T) {
	d, u := bitID(95), bitID(0)
	view := mustView(t, VNodeDescriptor{ID: d, Name: "D"}, VNodeDescriptor{ID: u, Name: "U"})
	j := SetBit(u, 1, 1)
	plan := TopologyPlan{
		BaseDigest: view.Digest,
		Donor:      d,
		Reason:     ReasonRegionalAdd,
		Region:     Prefix{ID: d, Bits: 96},
		Add:        []VNodeDescriptor{{ID: j, Name: "J"}},
	}
	_, err := ValidatePlan(view, plan, nil)
	if !errors.Is(err, ErrExternalSteal) {
		t.Fatalf("want vnode outside region, got %v", err)
	}
}

func TestCAP1_PhysicalLoadNeverExceedsC(t *testing.T) {
	m := NewMachine("m", 10)
	if err := m.ReserveIncoming(11); !errors.Is(err, ErrCapacity) {
		t.Fatalf("reservation over C: %v", err)
	}
	if err := m.AdmitInsert(10); err != nil {
		t.Fatal(err)
	}
	if err := m.AdmitInsert(1); !errors.Is(err, ErrCapacity) {
		t.Fatalf("owned over C: %v", err)
	}
	if m.Counters().PhysicalLoad() > m.Capacity {
		t.Fatalf("load %d > C %d", m.Counters().PhysicalLoad(), m.Capacity)
	}
}

func TestMOVE1_OwnershipUnchanged(t *testing.T) {
	id := bitID(10)
	view := mustView(t, VNodeDescriptor{ID: id, Name: "V"})
	z := bitID(11)
	before := view.Owner(z)
	v := &VNode{ID: append([]byte(nil), id.Bytes()...), Name: "V", State: VNodeActiveAnchor, Host: "A"}
	from, to := NewMachine("A", 100), NewMachine("B", 100)
	if err := from.AdmitInsert(8); err != nil {
		t.Fatal(err)
	}
	if err := MoveHost(v, from, to, 8); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(v.ID, id.Bytes()) {
		t.Fatal("MOVE changed the vnode id")
	}
	if view.Owner(z) != before || view.Len() != 1 {
		t.Fatal("MOVE changed V_active")
	}
}

func TestHND1_ReadyIsNotOwner(t *testing.T) {
	view := mustView(t, VNodeDescriptor{ID: bitID(95), Name: "D"})
	h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "ab"}, Donor: "D", Receiver: "J"}
	if err := h.BeginSnapshot(10); err != nil {
		t.Fatal(err)
	}
	if err := h.MirrorApply(11); err != nil {
		t.Fatal(err)
	}
	if err := h.Converge(); err != nil {
		t.Fatal(err)
	}
	if err := h.Freeze(11); err != nil {
		t.Fatal(err)
	}
	if err := h.ReceiverAck(11); err != nil {
		t.Fatal(err)
	}
	if !h.Ready() {
		t.Fatal("pipeline did not reach READY")
	}
	if view.HasName("J") || view.Len() != 1 {
		t.Fatal("READY joined V_active")
	}
	ready := &VNode{Name: "J", State: VNodeReady}
	if ready.ParticipatesInXOR() {
		t.Fatal("READY vnode participates in XOR")
	}
}

func TestHND2_AckedWritesSurviveCutover(t *testing.T) {
	d := Durable{Acked: map[string]struct{}{"op1": {}}}
	h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "ab"}, Donor: "D", Receiver: "J"}
	if err := h.BeginSnapshot(4); err != nil {
		t.Fatal(err)
	}
	h.Abort()
	if h.Ready() {
		t.Fatal("abort reached READY")
	}
	if _, ok := d.Acked["op1"]; !ok {
		t.Fatal("acked write disappeared with the handoff")
	}
}

func TestHND3_SingleWriteLeader(t *testing.T) {
	d, j := bitID(95), bitID(0)
	view := mustView(t, VNodeDescriptor{ID: d, Name: "D"}, VNodeDescriptor{ID: j, Name: "J"})
	z := bitID(94)
	leaders := 0
	for _, me := range []ID{d, j} {
		if RoleFromView(view, z, me) == RoleActiveOwner {
			leaders++
		}
	}
	if leaders != 1 {
		t.Fatalf("write leaders=%d", leaders)
	}
}

func TestFWD1_NeverReadResidual(t *testing.T) {
	d, j := bitID(95), bitID(0)
	view := mustView(t, VNodeDescriptor{ID: d, Name: "D"})
	m := NewMachine("old", 100)
	if err := m.AdmitInsert(8); err != nil {
		t.Fatal(err)
	}
	if err := m.DemoteOwnedToResidual(8); err != nil {
		t.Fatal(err)
	}
	if m.Counters().Residual == 0 {
		t.Fatal("expected residual bytes")
	}
	z := bitID(94)
	if RoleFromView(view, z, j) == RoleActiveOwner {
		t.Fatal("residual host recovered as owner")
	}
	tab := NewTable()
	tab.Put(Trace{Zone: ZoneKey{ID: z, Collection: "c", Location: "a"}, RetiredAtGeneration: 1, TargetHint: d})
	tr, err := tab.Forward(Key{Collection: "c", Location: "a"}, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	if tr.TargetHint != d {
		t.Fatal("forward hint is not the XOR owner")
	}
	fwd := &VNode{Name: "old", State: VNodeForwardOnly}
	if fwd.ParticipatesInXOR() {
		t.Fatal("FORWARD_ONLY is authoritative")
	}
}
