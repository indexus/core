package tree

import (
	"math/rand/v2"
	"testing"
)

func cellDepths(active []VNodeDescriptor) (minDepth, maxDepth int) {
	minDepth = 1 << 30
	for _, v := range active {
		d := 0
		for _, o := range active {
			if o.ID != v.ID {
				d = max(d, int(CommonPrefixLen(v.ID, o.ID))+1)
			}
		}
		minDepth, maxDepth = min(minDepth, d), max(maxDepth, d)
	}
	return
}

// JOIN-1: sequential joins through JoinHint keep cell sizes within a factor 2
// (depths differ by at most one), whatever the count; random ids do not.
func TestJOIN1_HintedJoinsKeepCellsWithinFactorTwo(t *testing.T) {
	rng := rand.New(rand.NewPCG(21, 22))
	for _, n := range []int{2, 3, 7, 16, 24, 64, 100} {
		hinted := []VNodeDescriptor{{ID: JoinHint(nil, rng)}}
		random := []VNodeDescriptor{{ID: JoinHint(nil, rng)}}
		for len(hinted) < n {
			hinted = append(hinted, VNodeDescriptor{ID: JoinHint(hinted, rng)})
			random = append(random, VNodeDescriptor{ID: JoinHint(nil, rng)})
		}
		lo, hi := cellDepths(hinted)
		if hi-lo > 1 {
			t.Fatalf("n=%d: hinted cell depths %d..%d differ by more than one", n, lo, hi)
		}
		rlo, rhi := cellDepths(random)
		t.Logf("n=%3d hinted largest/smallest cell = 2^%d, random = 2^%d", n, hi-lo, rhi-rlo)
	}
}
