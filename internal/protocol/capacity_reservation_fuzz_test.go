package protocol

import "testing"

func FuzzReservationNeverExceedsC(f *testing.F) {
	f.Add(int64(100), uint8(0), int64(3))
	f.Add(int64(10), uint8(1), int64(1))
	f.Fuzz(func(t *testing.T, cap int64, op uint8, n int64) {
		if cap < 1 {
			cap = 1
		}
		if cap > 10_000 {
			cap = 10_000
		}
		if n < 0 {
			n = -n
		}
		if n == 0 {
			n = 1
		}
		if n > cap {
			n = cap
		}
		a := New("fuzz", cap)
		for i := 0; i < 64; i++ {
			switch op % 8 {
			case 0:
				_ = a.Admit(n)
			case 1:
				_ = a.ReserveIncoming(n)
			case 2:
				_ = a.ConvertReservedToStaging(n)
			case 3:
				_ = a.ActivateStaging(n)
			case 4:
				_ = a.DemoteOwnedToResidual(n)
			case 5:
				_ = a.DropResidual(n)
			case 6:
				_ = a.ReleaseStaging(n)
			default:
				_ = a.ReleaseReservation(n)
			}
			op++
			if got := a.Disk(); got > a.Cap() {
				t.Fatalf("PhysicalLoad %d > C %d after op %d", got, a.Cap(), op)
			}
		}
	})
}
