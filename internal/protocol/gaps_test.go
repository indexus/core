package protocol

import (
	"sync"
	"testing"

	"github.com/indexus/go-indexus-core/internal/testoracle"
)

func TestHND4_FreezePartitionsMutations(t *testing.T) {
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
	if err := h.MirrorApply(12); err == nil {
		t.Fatal("seq > F was applied after freeze")
	}
	if h.AppliedSeq != 11 || h.FreezeSeq != 11 {
		t.Fatalf("applied=%d F=%d", h.AppliedSeq, h.FreezeSeq)
	}
}

func TestHND4_WriteRacingFreezeHasNoThirdCase(t *testing.T) {
	for trial := 0; trial < 200; trial++ {
		h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "ab"}, Donor: "D", Receiver: "J"}
		if err := h.BeginSnapshot(1); err != nil {
			t.Fatal(err)
		}
		if err := h.MirrorApply(2); err != nil {
			t.Fatal(err)
		}
		if err := h.Converge(); err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		var writeErr, freezeErr error
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			writeErr = h.MirrorApply(3)
		}()
		go func() {
			defer wg.Done()
			<-start
			freezeErr = h.Freeze(2)
		}()
		close(start)
		wg.Wait()
		applied := writeErr == nil
		frozen := freezeErr == nil
		switch {
		case applied && frozen:
			t.Fatalf("trial %d: seq 3 acked and F=2 both succeeded", trial)
		case applied && !frozen:
			if h.AppliedSeq != 3 {
				t.Fatalf("trial %d: acked seq not applied", trial)
			}
		case !applied && frozen:
			if h.FreezeSeq != 2 || h.AppliedSeq > h.FreezeSeq {
				t.Fatalf("trial %d: parked write still inside F applied=%d F=%d", trial, h.AppliedSeq, h.FreezeSeq)
			}
		default:
			t.Fatalf("trial %d: neither write nor freeze landed write=%v freeze=%v", trial, writeErr, freezeErr)
		}
	}
}

func TestACT1_ChangedZonesMustBeReady(t *testing.T) {
	d := bitID(95)
	j := bitID(94)
	old := mustView(t, VNodeDescriptor{ID: d, Name: "D"})
	neu, err := Extend(old, VNodeDescriptor{ID: j, Name: "J"})
	if err != nil {
		t.Fatal(err)
	}
	zones := []ZoneKey{
		{Collection: "c", Location: "aa", ID: j},
		{Collection: "c", Location: "zz", ID: bitID(1)},
	}
	var changed []ZoneKey
	for _, z := range zones {
		if old.Owner(z.ID) != neu.Owner(z.ID) {
			changed = append(changed, z)
		}
	}
	if len(changed) == 0 {
		t.Fatal("fixture did not change an owner")
	}
	oracle := testoracle.OwnershipDiff([]ID{d}, []ID{d, j}, []ID{zones[0].ID, zones[1].ID})
	if len(oracle) != len(changed) {
		t.Fatalf("oracle changes %d component changes %d", len(oracle), len(changed))
	}
	if stolen := StolenIfActivated(old, neu, nil, zones); len(stolen) != len(changed) {
		t.Fatalf("unready activation stole %d want %d", len(stolen), len(changed))
	}
	moves := map[Key]*Move{}
	for _, z := range changed {
		m := NewMove(z, "D", "J")
		if err := m.OpenMirrorThenSnapshot(1); err != nil {
			t.Fatal(err)
		}
		if err := m.Pipeline.Converge(); err != nil {
			t.Fatal(err)
		}
		if err := m.Pipeline.Freeze(1); err != nil {
			t.Fatal(err)
		}
		if err := m.Pipeline.ReceiverAck(1); err != nil {
			t.Fatal(err)
		}
		moves[z.Key()] = m
	}
	if stolen := StolenIfActivated(old, neu, moves, zones); len(stolen) != 0 {
		t.Fatalf("ready zones still stolen: %+v", stolen)
	}
}

func TestHIER1_MaterializeWindows(t *testing.T) {
	h := &ZoneHandoff{Zone: Key{Collection: "c", Location: "a"}, Donor: "D", Receiver: "J"}
	if err := h.AllowMaterialize(); err != nil {
		t.Fatalf("before snapshot: %v", err)
	}
	if err := h.BeginSnapshot(1); err != nil {
		t.Fatal(err)
	}
	if err := h.AllowMaterialize(); err != nil {
		t.Fatalf("snapshot boundary: %v", err)
	}
	if err := h.MirrorApply(2); err != nil {
		t.Fatal(err)
	}
	if err := h.AllowMaterialize(); err != nil {
		t.Fatalf("during mirror: %v", err)
	}
	if err := h.Converge(); err != nil {
		t.Fatal(err)
	}
	if err := h.Freeze(2); err != nil {
		t.Fatal(err)
	}
	if err := h.AllowMaterialize(); err == nil {
		t.Fatal("during freeze must park the child")
	}
	if err := h.ReceiverAck(2); err != nil {
		t.Fatal(err)
	}
	if err := h.AllowMaterialize(); err == nil {
		t.Fatal("parent READY must park the child")
	}
}

func TestAUTO2_SingleSpikeDoesNotPinGrowth(t *testing.T) {
	var e RateEWMA
	e.Alpha = 0.2
	e.Observe(100)
	for i := 0; i < 40; i++ {
		e.Observe(0)
	}
	if e.Value > 1 {
		t.Fatalf("spike pinned growth at %v", e.Value)
	}
}
