// Package causal separates convergent routing knowledge from exclusive write
// authority. Geometry belongs to internal/tree.
package causal

import "github.com/indexus/go-indexus-core/internal/tree"

// internal/storage still names the geometry through causal; its rewrite
// belongs to the storage lot. Nothing else may use these.

// Deprecated: use tree.Region.
type Region = tree.Region

// Deprecated: use tree.Cell.
func Cell(view *tree.View, name string) (tree.Region, error) {
	return tree.Cell(view, name)
}

// Deprecated: use tree.CoversRegions.
func Covers(region tree.Region, pieces []tree.Region) bool {
	return tree.CoversRegions(region, pieces)
}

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
