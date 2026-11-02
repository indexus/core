package protocol_test

import (
	"testing"

	protocol "github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/testoracle"
)

func TestGuard_SingleCompetitor(t *testing.T) {
	d := protocol.SetBit(protocol.ID{}, 95, 1)
	u := protocol.SetBit(protocol.ID{}, 0, 1)
	if got, want := protocol.GuardBit(d, []protocol.ID{d, u}), testoracle.GuardSlow(d, []protocol.ID{d, u}); got != want || got != 1 {
		t.Fatalf("g(D)=%d slow=%d", got, want)
	}
}

func TestGuard_ClosestPrefixCompetitorWins(t *testing.T) {
	d := protocol.SetBit(protocol.ID{}, 0, 1)
	near := protocol.SetBit(d, 40, 1)
	far := protocol.SetBit(protocol.ID{}, 1, 1)
	g := protocol.GuardBit(d, []protocol.ID{d, near, far})
	if g != 41 {
		t.Fatalf("g(D)=%d want 41 (1+LCP with nearest)", g)
	}
}

func TestGuard_DuplicateRejected(t *testing.T) {
	d := protocol.SetBit(protocol.ID{}, 3, 1)
	if protocol.GuardBit(d, []protocol.ID{d, d}) != 0 {
		t.Fatal("duplicate of D is not a competitor")
	}
}

func TestGuard_AtBit95(t *testing.T) {
	d := protocol.ID{}
	u := protocol.SetBit(d, 95, 1)
	g := protocol.GuardBit(d, []protocol.ID{d, u})
	if g != 96 {
		t.Fatalf("max LCP=95 ⇒ g(D)=%d want 96", g)
	}
	if _, err := protocol.ForkID(d, g, 1, u); err == nil {
		t.Fatal("g(D)=96 must not yield a legal fork bit")
	}
}

func TestGuard_NoSafeBit(t *testing.T) {
	d := packedAllButLast()
	u := protocol.SetBit(d, 95, 1-protocol.Bit(d, 95))
	g := protocol.GuardBit(d, []protocol.ID{d, u})
	if g != 96 {
		t.Fatalf("g=%d", g)
	}
	_, ok := protocol.FirstDiffFrom(d, packedAllButLast(), g)
	if ok {
		t.Fatal("no bit ≥96 exists")
	}
}

func packedAllButLast() protocol.ID {
	var id protocol.ID
	for i := uint8(0); i < 95; i++ {
		id = protocol.SetBit(id, i, 1)
	}
	return id
}

func TestGuard_Bit95ExactlyOneSplit(t *testing.T) {
	d := protocol.SetBit(protocol.ID{}, 94, 1)
	u := protocol.SetBit(d, 94, 1-protocol.Bit(d, 94))
	g := protocol.GuardBit(d, []protocol.ID{d, u})
	if g != 95 {
		t.Fatalf("LCP=94 ⇒ g(D)=%d want 95", g)
	}
	z1 := protocol.SetBit(d, 95, 1-protocol.Bit(d, 95))
	b, ok := protocol.FirstDiffFrom(d, z1, g)
	if !ok || b != 95 {
		t.Fatalf("zone diverging at 95 must fork at 95, got bit=%d ok=%v", b, ok)
	}
	if _, err := protocol.ForkID(d, b, protocol.Bit(z1, b), z1); err != nil {
		t.Fatal(err)
	}
	z2 := d
	if _, ok := protocol.FirstDiffFrom(d, z2, g); ok {
		t.Fatal("zone matching D from bit 95 is a safe-atom")
	}
}

func TestHotSplitAddressFlipsExactlyOneBit(t *testing.T) {
	d := protocol.ID{0x5a, 0xa5, 0xff, 0x01}
	for bit := uint8(0); bit < 96; bit++ {
		j, err := protocol.HotSplitAddress(d, bit)
		if err != nil {
			t.Fatalf("bit %d: %v", bit, err)
		}
		got, ok := protocol.SingleDiffBit(d, j)
		if !ok || got != bit {
			t.Fatalf("bit %d produced sole difference %d ok=%v", bit, got, ok)
		}
		if protocol.Bit(j, bit) == protocol.Bit(d, bit) {
			t.Fatalf("bit %d was not flipped", bit)
		}
	}
}

func TestHotSplitAddressRejectsReservedZero(t *testing.T) {
	d := protocol.SetBit(protocol.ID{}, 95, 1)
	if _, err := protocol.HotSplitAddress(d, 95); err == nil {
		t.Fatal("hot split produced the reserved zero ID")
	}
}

func FuzzGuardAgainstSlowLCP(f *testing.F) {
	f.Add([]byte{1}, []byte{2}, []byte{3})
	f.Fuzz(func(t *testing.T, a, b, c []byte) {
		d, u, w := protocol.FromSlice(a), protocol.FromSlice(b), protocol.FromSlice(c)
		if d.IsZero() {
			return
		}
		others := []protocol.ID{d, u, w}
		if protocol.GuardBit(d, others) != testoracle.GuardSlow(d, others) {
			t.Fatalf("g(D) diverged from slow LCP")
		}
	})
}
