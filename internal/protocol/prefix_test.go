package protocol

import "testing"

func TestGuardBitAndPrefix(t *testing.T) {
	d := SetBit(ID{}, 95, 1)
	u := SetBit(ID{}, 0, 1)
	g := GuardBit(d, []ID{d, u})
	if g != 1 {
		t.Fatalf("g(D)=%d want 1", g)
	}
	p := Prefix{ID: d, Bits: 0}
	if !p.Contains(u) {
		t.Fatal("0-bit prefix must contain every id")
	}
	p = Prefix{ID: d, Bits: g}
	if p.Contains(u) {
		t.Fatal("guard prefix must not contain the defining neighbor")
	}
	if g2 := GuardBit(d, nil); g2 != 0 {
		t.Fatalf("solo g(D)=%d", g2)
	}
}

func TestFirstDiffFrom(t *testing.T) {
	a := ID{}
	b := SetBit(a, 10, 1)
	got, ok := FirstDiffFrom(a, b, 0)
	if !ok || got != 10 {
		t.Fatalf("diff=%d ok=%v", got, ok)
	}
	if _, ok := FirstDiffFrom(a, b, 11); ok {
		t.Fatal("no diff at or after 11")
	}
}
