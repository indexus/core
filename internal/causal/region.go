// Package causal separates convergent routing knowledge from exclusive write
// authority. Geometry belongs to the protocol kernel.
package causal

import "github.com/indexus/go-indexus-core/internal/protocol"

// Region aliases the kernel geometry; proofs and plans use the same rules.
type Region = protocol.Region

func Cell(view *protocol.View, name string) (Region, error) {
	return protocol.Cell(view, name)
}
func Covers(region Region, pieces []Region) bool {
	return protocol.CoversRegions(region, pieces)
}

// Reaches reports whether at least one piece exists and every piece meets the
// region. An activation proves acquisition of part of its cell (ACT-1); the
// rest is acquired while the vnode already routes, requests for regions it
// does not hold being forwarded along durable authority. A grant larger than
// the cell is allowed: maintenance returns the excess to its XOR owners.
func Reaches(region Region, pieces []Region) bool {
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

// FullMask pins every bit of a 96-bit ID. Point(id) is the cube that contains
// only that identifier, used as a per-zone activation proof.
var FullMask = protocol.ID{255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255}

func Point(id protocol.ID) Region { return Region{Mask: FullMask, Value: id} }
