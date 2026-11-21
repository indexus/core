package protocol

import (
	"fmt"

	"github.com/indexus/go-indexus-core/internal/tree"
)

// Move is one zone transfer from donor to receiver. It does not change
// V_active. The mesh flips deeper zones first, so children freeze before
// their parent (FLIP-UNIT).
type Move struct {
	Zone     tree.ZoneKey
	Donor    string
	Receiver string
}

func NewMove(zone tree.ZoneKey, donor, receiver string) *Move {
	return &Move{Zone: zone, Donor: donor, Receiver: receiver}
}

// ErrRhoDiverged means the mirror cannot catch up: abandon without owner change.
var ErrRhoDiverged = fmt.Errorf("mirror ρ ≥ 1")
