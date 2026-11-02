package modelcheck

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"

	protocol "github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/testoracle"
)

const bits uint8 = 4

type Phase uint8

const (
	PhaseIdle Phase = iota
	PhaseReserved
	PhaseSnapshot
	PhaseMirroring
	PhaseFrozen
	PhaseAckedF
	PhaseIntentPending
	PhaseCommitted
	PhasePromoted
	PhaseAborted
)

func (p Phase) String() string {
	return [...]string{
		"IDLE", "RESERVED", "SNAPSHOT", "MIRRORING",
		"FROZEN", "ACKED_F", "INTENT", "COMMITTED", "PROMOTED", "ABORTED",
	}[p]
}

type Ledger struct {
	C, Owned, Residual, Staging, Reserved int64
}

func (l Ledger) Physical() int64 {
	return l.Owned + l.Residual + l.Staging + l.Reserved
}

type Write struct {
	OpID  string
	Zone  protocol.ID
	Acked bool
	Park  bool
}

type World struct {
	Store  *protocol.TopologyStore
	Donor  protocol.ID
	Join   protocol.ID
	Zones  []protocol.ID
	Keys   []protocol.ID
	M1, M2 Ledger
	Load   int64

	Phase    Phase
	Pipeline *protocol.ZoneHandoff
	Frozen   bool

	Durable protocol.Durable

	Writes map[string]Write
	Seq    uint64

	// VolatileThinksDonorOwner is process memory. Recovery MUST ignore it.
	VolatileThinksDonorOwner bool
	Crashed                  bool
	DropDone                 bool
	ForwardHops              int
	Crashes                  int
	Pressure                 float64
	Target                   float64
	Planning                 bool
}

func NewWorld() *World {
	d := protocol.ID(testoracle.Packed(1, bits))
	z0 := protocol.ID(testoracle.Packed(2, bits))
	j := z0 // join captures z0 by XOR identity
	view := protocol.NewView(1)
	_ = view.Add("D", d)
	store := protocol.NewTopologyStore(view)
	var keys []protocol.ID
	for n := uint64(0); n < 1<<bits; n++ {
		id := protocol.ID(testoracle.Packed(n, bits))
		if !id.IsZero() {
			keys = append(keys, id)
		}
	}
	w := &World{
		Store:                    store,
		Donor:                    d,
		Join:                     j,
		Zones:                    []protocol.ID{z0, protocol.ID(testoracle.Packed(3, bits)), protocol.ID(testoracle.Packed(4, bits))},
		Keys:                     keys,
		M1:                       Ledger{C: 100, Owned: 30},
		M2:                       Ledger{C: 100},
		Load:                     10,
		Pipeline:                 &protocol.ZoneHandoff{Zone: protocol.Key{Collection: "c", Location: "aa"}},
		Writes:                   map[string]Write{},
		VolatileThinksDonorOwner: true,
		Pressure:                 75,
		Target:                   50,
		Durable: protocol.Durable{
			View:  cloneView(view),
			Acked: map[string]struct{}{},
			OpIDs: map[string]struct{}{},
		},
	}
	return w
}

func cloneView(v *protocol.View) *protocol.View {
	if v == nil {
		return protocol.NewView(0)
	}
	out := protocol.NewView(v.Generation)
	for _, d := range v.Active {
		_ = out.Add(d.Name, d.ID)
	}
	return out
}

func (w *World) clone() *World {
	c := *w
	c.Store = protocol.NewTopologyStore(cloneView(w.Store.Current()))
	c.Zones = append([]protocol.ID(nil), w.Zones...)
	c.Keys = append([]protocol.ID(nil), w.Keys...)
	c.Writes = make(map[string]Write, len(w.Writes))
	for k, v := range w.Writes {
		c.Writes[k] = v
	}
	if w.Pipeline != nil {
		// Exploration is single-threaded. Clone the logical state, never the
		// mutex used by the production mirror receiver.
		p := w.Pipeline
		c.Pipeline = &protocol.ZoneHandoff{
			Zone: p.Zone, Donor: p.Donor, Receiver: p.Receiver,
			Phase: p.Phase, SnapshotSeq: p.SnapshotSeq,
			FreezeSeq: p.FreezeSeq, AppliedSeq: p.AppliedSeq,
			MirrorOpen: p.MirrorOpen, Frozen: p.Frozen,
		}
	}
	c.Durable.View = cloneView(w.Durable.View)
	if w.Durable.Intent != nil {
		in := *w.Durable.Intent
		c.Durable.Intent = &in
	}
	c.Durable.Acked = make(map[string]struct{}, len(w.Durable.Acked))
	for k := range w.Durable.Acked {
		c.Durable.Acked[k] = struct{}{}
	}
	c.Durable.OpIDs = make(map[string]struct{}, len(w.Durable.OpIDs))
	for k := range w.Durable.OpIDs {
		c.Durable.OpIDs[k] = struct{}{}
	}
	return &c
}

func (w *World) hash() [32]byte {
	h := sha256.New()
	v := w.Store.Current()
	_, _ = h.Write(v.Digest[:])
	_ = binary.Write(h, binary.LittleEndian, uint64(w.Phase))
	_ = binary.Write(h, binary.LittleEndian, w.M1.Physical())
	_ = binary.Write(h, binary.LittleEndian, w.M2.Physical())
	_ = binary.Write(h, binary.LittleEndian, uint64(len(w.Writes)))
	_ = binary.Write(h, binary.LittleEndian, uint8(w.Durable.Status))
	if w.Frozen {
		_, _ = h.Write([]byte{1})
	}
	if w.DropDone {
		_, _ = h.Write([]byte{2})
	}
	keys := make([]string, 0, len(w.Writes))
	for k := range w.Writes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		_, _ = h.Write([]byte(k))
		if w.Writes[k].Acked {
			_, _ = h.Write([]byte{1})
		}
		if w.Writes[k].Park {
			_, _ = h.Write([]byte{2})
		}
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

type checkError struct{ msg string }

func (e checkError) Error() string { return e.msg }

func (w *World) Invariants() error {
	view := w.Store.Current()
	active := make([]protocol.ID, 0, view.Len())
	for _, d := range view.Active {
		active = append(active, d.ID)
	}
	for _, z := range w.Keys {
		if view.Owner(z) != testoracle.OwnerSlow(z, active) {
			return checkError{fmt.Sprintf("owner(z)≠argminXOR z=%v", z)}
		}
	}
	if w.M1.Physical() > w.M1.C || w.M2.Physical() > w.M2.C {
		return checkError{"PhysicalLoad > C"}
	}
	for _, z := range w.Zones {
		owner := view.Owner(z)
		leaders := 0
		if w.Phase < PhaseCommitted {
			if owner == w.Donor {
				leaders = 1
			}
		} else {
			if owner.IsZero() {
				return checkError{"committed view has no owner"}
			}
			leaders = 1
		}
		if leaders > 1 {
			return checkError{"two write leaders"}
		}
	}
	if w.Phase >= PhaseCommitted && w.Store.Current().HasID(w.Join) {
		z0 := w.Zones[0]
		if protocol.RoleFromView(view, z0, w.Donor) == protocol.RoleActiveOwner {
			return checkError{"donor recovered as owner of handed-off zone after CAS"}
		}
		if protocol.RoleFromView(view, z0, w.Join) != protocol.RoleActiveOwner {
			return checkError{"join is not owner of handed-off zone after CAS"}
		}
	}
	for op, wr := range w.Writes {
		if !wr.Acked {
			continue
		}
		if _, ok := w.Durable.Acked[op]; !ok {
			return checkError{fmt.Sprintf("ACK %s not durable", op)}
		}
	}
	return nil
}
