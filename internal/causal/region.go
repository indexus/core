// Package causal separates convergent routing knowledge from exclusive write
// authority. Geometry belongs to internal/tree.
package causal

import "github.com/indexus/go-indexus-core/internal/tree"

// Reaches reports whether at least one piece exists and every piece meets the
// region. An activation proves acquisition of part of its cell (ACT-1); the
// rest is acquired while the vnode already routes, requests for regions it
// does not hold being forwarded along durable authority. A grant larger than
// the cell is allowed: maintenance returns the excess to its XOR owners.
func Reaches(region tree.Region, pieces []tree.Region) bool {
	if len(pieces) == 0 {
		return false
	}
	for _, piece := range pieces {
		if _, ok := region.Intersect(piece); !ok {
			return false
		}
	}
	return true
}
