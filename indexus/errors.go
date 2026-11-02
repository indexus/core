package indexus

import (
	"errors"
	"fmt"
	"github.com/indexus/go-indexus-core/internal/storage"
)

// ErrLeaving is returned while a node drains. Ingress and inbound transfers
// must be refused so SoftLeave can converge: accepting a write re-owns the
// zone that was just handed off.
var ErrLeaving = errors.New("node is leaving")

// ErrPeerBusy is returned when a forward target answers 503 (queue/memory
// full). Callers should fail fast and back off rather than burn the local
// forwardRate budget on a peer that cannot accept work.
var ErrPeerBusy = errors.New("peer ingress full")

// ErrOwnerUnavailable is returned when the XOR-nearest owner is quarantined
// and no live peer can take the write. Callers should hold/requeue rather than
// fall back to self and re-own a zone that still belongs elsewhere.
var ErrOwnerUnavailable = errors.New("nearest owner unavailable")

// ErrHandoffFrozen is returned when the XOR owner has frozen a zone for
// cutover. The write is not ACKed on the old leader (docs/protocol/07 §4).
var ErrHandoffFrozen = errors.New("zone frozen for handoff")

// ErrDelegatedTo is returned when a write reaches a locally owned ancestor
// that has marked a covering child as living elsewhere. Callers forward by
// XOR of the item location; they must not garage the write as an ownership law.
type ErrDelegatedTo struct {
	Child string
	Peer  string
}

func (e ErrDelegatedTo) Error() string {
	if e.Peer == "" {
		return fmt.Sprintf("delegated to anonymous holder of %s", e.Child)
	}
	return fmt.Sprintf("delegated to %s for %s", e.Peer, e.Child)
}

func (e ErrDelegatedTo) Is(target error) bool {
	_, ok := target.(ErrDelegatedTo)
	return ok
}

// HandoffHeader marks a write on /item as a forward from another node rather
// than a client write, so the receiver can tell load already inside the mesh
// from load arriving at its door.
const HandoffHeader = "X-Indexus-Handoff"

// ErrNotReady rejects data operations until a durable runtime is attached.
var ErrNotReady = storage.ErrNotReady
