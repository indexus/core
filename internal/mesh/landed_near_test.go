package mesh

import (
	"testing"

	"github.com/indexus/go-indexus-core/internal/tree"
)

// A planned vnode lands under a fresh name sharing its target's first 64
// bits; the donor, which shares them too in a deep zone, does not land it.
func TestLandedNearIgnoresTheDonor(t *testing.T) {
	t.Parallel()
	var donor, target, joined tree.ID
	for i := range 10 {
		donor[i], target[i], joined[i] = 0xaa, 0xaa, 0xaa
	}
	target[10] = 0x80 // the fork: bit 80, deeper than 64
	joined[10], joined[11] = 0x80, 0x5a
	view := tree.NewView(1)
	if err := view.Add(tree.EncodeName(donor), donor); err != nil {
		t.Fatal(err)
	}
	if landedNear(view, donor, target) {
		t.Fatal("the donor landed its own scale-up")
	}
	if err := view.Add(tree.EncodeName(joined), joined); err != nil {
		t.Fatal(err)
	}
	if !landedNear(view, donor, target) {
		t.Fatal("a joined vnode near the target did not land it")
	}
}

func landedNear(view *tree.View, donor, target tree.ID) bool {
	need := min(64, int(tree.CommonPrefixLen(donor, target))+1)
	for _, v := range view.Active {
		if v.ID != donor && int(tree.CommonPrefixLen(v.ID, target)) >= need {
			return true
		}
	}
	return false
}
