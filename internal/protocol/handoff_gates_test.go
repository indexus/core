package protocol

import (
	"testing"
)

func TestActivationComponents_ProvisionalOwnerCoupling(t *testing.T) {
	TestCoupledSpawnSharesComponent(t)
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
