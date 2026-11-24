package tree

// CoalesceRegions returns the parent of two exact binary siblings. Geometric
// similarity or an overlap is insufficient: their union must be exactly parent.
func CoalesceRegions(a, b Region) (Region, bool) {
	if !a.Valid() || !b.Valid() || a.Mask != b.Mask {
		return Region{}, false
	}
	at := -1
	var bit byte
	for i := range a.Mask {
		d := a.Value[i] ^ b.Value[i]
		if d == 0 {
			continue
		}
		if at >= 0 || d&(d-1) != 0 || a.Mask[i]&d == 0 {
			return Region{}, false
		}
		at, bit = i, d
	}
	if at < 0 {
		return Region{}, false
	}
	parent := a
	parent.Mask[at] &^= bit
	parent.Value[at] &^= bit
	return parent, true
}
