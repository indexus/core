package protocol

import "fmt"

// Move is one zone transfer from donor to receiver. It does not change
// V_active; BuildDAG orders moves so children freeze before their parent.
type Move struct {
	Zone     ZoneKey
	Donor    string
	Receiver string
}

func NewMove(zone ZoneKey, donor, receiver string) *Move {
	return &Move{Zone: zone, Donor: donor, Receiver: receiver}
}

// ErrRhoDiverged means the mirror cannot catch up: abandon without owner change.
var ErrRhoDiverged = fmt.Errorf("mirror ρ ≥ 1")
