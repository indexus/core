package indexus

import "testing"

func TestItemsUnderEveryLetterAreCounted(t *testing.T) {
	base := BASE64
	p := newReadProjection(base.Root(), base)

	// One item per alphabet letter, so "_" and "-" are exercised alongside the
	// alphanumerics they are usually lost behind.
	for i := 0; i < base.Length(); i++ {
		location := base.CharAt(i)
		p.add(location, "id"+location, []float64{1})
	}

	if got := p.result(base.Root()).Count(); got != base.Length() {
		t.Fatalf("counted %d items under the root, want %d", got, base.Length())
	}
}
