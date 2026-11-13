package protocol

import "sort"

// LoadSplitCandidate is one XOR embranchement that splits exclusive weight
// without emptying the donor.
type LoadSplitCandidate struct {
	ForkBit int
	SideBit byte
	Donate  int
	Keep    int
}

// LoadSplitForkCandidates lists every safe ~½ fork, best (closest to half) first.
// Only bits where exclusive leaves actually vary can appear (w∈(0,total)).
func LoadSplitForkCandidates(self []byte, ownIDs [][]byte, weights []int) []LoadSplitCandidate {
	if len(self) == 0 || len(ownIDs) == 0 || len(ownIDs) != len(weights) {
		return nil
	}
	total := 0
	for _, w := range weights {
		if w > 0 {
			total += w
		}
	}
	if total < 2 {
		return nil
	}
	target := total / 2
	idBits := len(self) * 8
	out := make([]LoadSplitCandidate, 0, 16)
	for b := 0; b < idBits; b++ {
		side := bitAt(self, b) ^ 1
		w := 0
		for i, id := range ownIDs {
			if len(id) == 0 {
				continue
			}
			if bitAt(id, b) == side {
				ww := weights[i]
				if ww < 1 {
					ww = 1
				}
				w += ww
			}
		}
		if w == 0 || w >= total {
			continue
		}
		remain := total - w
		if remain*5 < total {
			continue
		}
		out = append(out, LoadSplitCandidate{ForkBit: b, SideBit: side, Donate: w, Keep: remain})
	}
	sort.Slice(out, func(i, j int) bool {
		ei := out[i].Donate - target
		if ei < 0 {
			ei = -ei
		}
		ej := out[j].Donate - target
		if ej < 0 {
			ej = -ej
		}
		if ei != ej {
			return ei < ej
		}
		return out[i].ForkBit < out[j].ForkBit
	})
	return out
}

func bitAt(id []byte, i int) byte {
	if i < 0 || i/8 >= len(id) {
		return 0
	}
	return id[i/8] >> (7 - i%8) & 1
}
