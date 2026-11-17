// Package convergent is the transport-free core of convergent replication
// (docs/design/convergent-replication.md): dots, per-ID versions, the merge
// rule, version vectors, the replica set R(z) and the state machine of one
// zone replica. It imports no storage and no network code.
package convergent

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
)

// Incarnation names one store lifetime: a disk incarnation. A store that
// loses its disk comes back with a new one.
type Incarnation string

// Dot is the unique identity of one write: the writer's incarnation and a
// counter that increases by one per write on that store.
type Dot struct {
	Incarnation Incarnation
	Counter     uint64
}

// Version is one stored version of a record ID (section 4 of the design).
type Version struct {
	ID      string
	Ver     uint64 // zone Lamport clock of the writer, plus one
	Deleted bool
	Value   int64    // counted in aggregates when live
	Digest  [32]byte // of ID, Deleted and Value
	Dot     Dot
}

// NewVersion builds a version and its digest.
func NewVersion(id string, ver uint64, deleted bool, value int64, dot Dot) Version {
	if deleted {
		value = 0
	}
	return Version{ID: id, Ver: ver, Deleted: deleted, Value: value, Digest: contentDigest(id, deleted, value), Dot: dot}
}

func contentDigest(id string, deleted bool, value int64) [32]byte {
	h := sha256.New()
	h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(id))))
	h.Write([]byte(id))
	if deleted {
		h.Write([]byte{1})
	} else {
		h.Write([]byte{0})
	}
	h.Write(binary.BigEndian.AppendUint64(nil, uint64(value)))
	return [32]byte(h.Sum(nil))
}

// Wins reports whether a beats b, two versions of the same ID. The order is
// total: higher Ver, then deleted, then smaller digest, then smaller dot. It
// reads no clock.
func Wins(a, b Version) bool {
	if a.Ver != b.Ver {
		return a.Ver > b.Ver
	}
	if a.Deleted != b.Deleted && injected != NoDeleteWins {
		return a.Deleted
	}
	if injected == NoDigestRule {
		return false
	}
	if c := bytes.Compare(a.Digest[:], b.Digest[:]); c != 0 {
		return c < 0
	}
	if a.Dot.Incarnation != b.Dot.Incarnation {
		return a.Dot.Incarnation < b.Dot.Incarnation
	}
	return a.Dot.Counter < b.Dot.Counter
}

// Receipt remembers the result of a request ID so a retry on any replica
// returns it. Command is the digest of the request's content.
type Receipt struct {
	RequestID string
	Command   [32]byte
	Result    Version
}

// receiptWins orders two receipts of one request ID: the smaller command
// digest, then the winning result. Two different commands under one ID can
// only meet after writers that could not see each other.
func receiptWins(a, b Receipt) bool {
	if c := bytes.Compare(a.Command[:], b.Command[:]); c != 0 {
		return c < 0
	}
	return Wins(a.Result, b.Result)
}
