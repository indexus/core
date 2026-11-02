package protocol

// Seq is the collection mutation counter a handoff barrier is cut against.
type Seq uint64

type MutationKind uint8

const (
	PutItem MutationKind = iota
	DeleteItem
	MaterializeChild
	RemoveChild
)

type Mutation struct {
	Seq     Seq
	Kind    MutationKind
	Payload []byte
}
