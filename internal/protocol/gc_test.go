package protocol

import "testing"

func TestGC1_ResidualDropRequiresDurabilityFence(t *testing.T) {
	m := NewMachine("D", 100)
	if err := m.AdmitInsert(8); err != nil {
		t.Fatal(err)
	}
	if err := m.DemoteOwnedToResidual(8); err != nil {
		t.Fatal(err)
	}
	before := m.Counters()
	allowed := 0
	for _, receiver := range []bool{false, true} {
		for _, activation := range []bool{false, true} {
			for _, forwardOnly := range []bool{false, true} {
				ok := MayDropResidual(receiver, activation, forwardOnly)
				if ok {
					allowed++
					continue
				}
				if m.Counters() != before {
					t.Fatal("a refused GC predicate changed residual")
				}
			}
		}
	}
	if allowed != 1 || !MayDropResidual(true, true, true) {
		t.Fatalf("allowed combinations=%d", allowed)
	}
	if m.Counters() != before {
		t.Fatal("evaluating the predicate deleted residual")
	}
}
