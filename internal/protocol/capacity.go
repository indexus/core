package protocol

import (
	"fmt"
	"sync"
)

// MachineID names a physical host. It is not a vnode and must not be used as
// an XOR ownership identity.
type MachineID string

// ErrCapacity is returned when a machine cannot admit or reserve more load.
var ErrCapacity = fmt.Errorf("machine capacity exceeded")

// ErrResidualMoveFreeze is a disk-driven MOVE refused because the donor still
// holds residual bytes from a previous handoff (docs/protocol/09-move-placement.md §4).
var ErrResidualMoveFreeze = fmt.Errorf("donor residual freeze")

// ResourceCounters are the four buckets that share one hard cap C
// (docs/protocol/04-protocol-spec.md C1–C3).
type ResourceCounters struct {
	Owned            int64
	Residual         int64
	Staging          int64
	ReservedIncoming int64
}

func (r ResourceCounters) PhysicalLoad() int64 {
	return r.Owned + r.Residual + r.Staging + r.ReservedIncoming
}

// ResourceOffer is what a machine advertises for P2P placement (Gate 3).
// XOR ownership is never derived from an offer.
type ResourceOffer struct {
	MachineID        MachineID
	AvailableDisk    int64
	AvailableWrite   int64
	AvailableNetwork int64
	ActiveHandoffs   int
	Residual         int64
	Generation       uint64
}

// Machine is the physical host. Several vnodes may share it. Capacity is never
// an XOR-ownership exception: a full machine refuses work or MOVE/spawns; it
// does not rewrite owner().
type Machine struct {
	mu          sync.Mutex
	ID          MachineID
	Capacity    int64 // C
	WriteCap    int64 // H
	Network     int64
	WriteLoad   int64
	MirrorLoad  int64
	CopyNetwork int64
	load        ResourceCounters
}

func NewMachine(id string, capacity int64) *Machine {
	return &Machine{ID: MachineID(id), Capacity: capacity}
}

func (m *Machine) Counters() ResourceCounters {
	if m == nil {
		return ResourceCounters{}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.load
}

func (m *Machine) availableLocked() int64 {
	return m.Capacity - m.load.PhysicalLoad()
}

// Offer snapshots placement capacity. Residual donors are still advertised so
// a planner can see them; BestDiskOffer skips them for disk-driven MOVE.
func (m *Machine) Offer(generation uint64) ResourceOffer {
	if m == nil {
		return ResourceOffer{}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return ResourceOffer{
		MachineID:        m.ID,
		AvailableDisk:    m.availableLocked(),
		AvailableWrite:   m.WriteCap - m.WriteLoad,
		AvailableNetwork: m.Network - m.CopyNetwork,
		Residual:         m.load.Residual,
		Generation:       generation,
	}
}

// BestDiskOffer picks the roomiest disk that is not a residual donor.
func BestDiskOffer(offers []ResourceOffer) (ResourceOffer, bool) {
	var best ResourceOffer
	found := false
	for _, o := range offers {
		if o.Residual > 0 || o.AvailableDisk <= 0 {
			continue
		}
		if !found || o.AvailableDisk > best.AvailableDisk {
			best, found = o, true
		}
	}
	return best, found
}

// ReserveIncoming persists a reservation before a copy starts (C2).
func (m *Machine) ReserveIncoming(n int64) error {
	if m == nil {
		return ErrCapacity
	}
	if n < 0 {
		return fmt.Errorf("negative reservation")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if n > m.availableLocked() {
		return ErrCapacity
	}
	m.load.ReservedIncoming += n
	return nil
}

// ConvertReservedToStaging moves reserved bytes into staging without double
// counting (C3).
func (m *Machine) ConvertReservedToStaging(n int64) error {
	if m == nil {
		return fmt.Errorf("nil machine")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if n < 0 || n > m.load.ReservedIncoming {
		return fmt.Errorf("reservation underflow")
	}
	m.load.ReservedIncoming -= n
	m.load.Staging += n
	return nil
}

// AdmitInsert reserves Owned for a new item. It MUST NOT ACK before this
// succeeds (C4).
func (m *Machine) AdmitInsert(n int64) error {
	if m == nil {
		return ErrCapacity
	}
	if n < 0 {
		return fmt.Errorf("negative insert")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if n > m.availableLocked() {
		return ErrCapacity
	}
	m.load.Owned += n
	return nil
}

// ReleaseOwned undoes an admit when the write is not ACKed (queue full, WAL fail).
func (m *Machine) ReleaseOwned(n int64) error {
	if m == nil {
		return fmt.Errorf("nil machine")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if n < 0 || n > m.load.Owned {
		return fmt.Errorf("owned underflow")
	}
	m.load.Owned -= n
	return nil
}

// ActivateStaging turns READY staging into owned after fenced activation.
func (m *Machine) ActivateStaging(n int64) error {
	if m == nil {
		return fmt.Errorf("nil machine")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if n < 0 || n > m.load.Staging {
		return fmt.Errorf("staging underflow")
	}
	m.load.Staging -= n
	m.load.Owned += n
	return nil
}

// DemoteOwnedToResidual is the donor side of activation: owned becomes residual.
func (m *Machine) DemoteOwnedToResidual(n int64) error {
	if m == nil {
		return fmt.Errorf("nil machine")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if n < 0 || n > m.load.Owned {
		return fmt.Errorf("owned underflow")
	}
	m.load.Owned -= n
	m.load.Residual += n
	return nil
}

// MayDropResidual is GC-1. Residual bytes may be deleted only when the
// receiver is durable through F, the topology activation is durable, and the
// donor is fenced FORWARD_ONLY. Any missing condition refuses the drop.
func MayDropResidual(receiverThroughF, activationDurable, donorForwardOnly bool) bool {
	return receiverThroughF && activationDurable && donorForwardOnly
}

// DropResidual releases residual after GC.
func (m *Machine) DropResidual(n int64) error {
	if m == nil {
		return fmt.Errorf("nil machine")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if n < 0 || n > m.load.Residual {
		return fmt.Errorf("residual underflow")
	}
	m.load.Residual -= n
	return nil
}

// ReleaseStaging aborts a copy after reserved bytes became staging.
func (m *Machine) ReleaseStaging(n int64) error {
	if m == nil {
		return fmt.Errorf("nil machine")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if n < 0 || n > m.load.Staging {
		return fmt.Errorf("staging underflow")
	}
	m.load.Staging -= n
	return nil
}

// ReleaseReservation aborts a copy and frees C.
func (m *Machine) ReleaseReservation(n int64) error {
	if m == nil {
		return fmt.Errorf("nil machine")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if n < 0 || n > m.load.ReservedIncoming {
		return fmt.Errorf("reservation underflow")
	}
	m.load.ReservedIncoming -= n
	return nil
}

// CanDonateDiskMove reports whether a new disk-driven MOVE may start from this host.
func (m *Machine) CanDonateDiskMove() bool {
	if m == nil {
		return false
	}
	return m.Counters().Residual == 0
}

// Usage is the four buckets that share one hard cap C (spec C1–C3).
type Usage = ResourceCounters

func (a *Account) Usage() Usage {
	if a == nil || a.m == nil {
		return Usage{}
	}
	return a.m.Counters()
}

func (a *Account) Disk() int64 {
	return a.Usage().PhysicalLoad()
}

func (a *Account) Cap() int64 {
	if a == nil || a.m == nil {
		return 0
	}
	return a.m.Capacity
}

// Account is the machine ledger facade. XOR ownership is never derived here.
type Account struct {
	m *Machine
}

func Wrap(m *Machine) *Account {
	return &Account{m: m}
}

func New(id string, capacity int64) *Account {
	return Wrap(NewMachine(id, capacity))
}

func (a *Account) Machine() *Machine {
	if a == nil {
		return nil
	}
	return a.m
}

// Admit reserves Owned for a new item. MUST NOT ACK before this succeeds (C4).
func (a *Account) Admit(n int64) error {
	if a == nil || a.m == nil {
		return ErrCapacity
	}
	return a.m.AdmitInsert(n)
}

func (a *Account) ReleaseOwned(n int64) error {
	if a == nil || a.m == nil {
		return ErrCapacity
	}
	return a.m.ReleaseOwned(n)
}

type Offer = ResourceOffer

func (a *Account) Offer(generation uint64) Offer {
	if a == nil || a.m == nil {
		return Offer{}
	}
	return a.m.Offer(generation)
}

func (a *Account) CanDonateDiskMove() bool {
	if a == nil || a.m == nil {
		return false
	}
	return a.m.CanDonateDiskMove()
}

type ReservationID int64

// ReserveIncoming persists a reservation before a copy starts (C2).
func (a *Account) ReserveIncoming(n int64) error {
	if a == nil || a.m == nil {
		return ErrCapacity
	}
	return a.m.ReserveIncoming(n)
}

func (a *Account) ConvertReservedToStaging(n int64) error {
	if a == nil || a.m == nil {
		return ErrCapacity
	}
	return a.m.ConvertReservedToStaging(n)
}

func (a *Account) ActivateStaging(n int64) error {
	if a == nil || a.m == nil {
		return ErrCapacity
	}
	return a.m.ActivateStaging(n)
}

func (a *Account) DemoteOwnedToResidual(n int64) error {
	if a == nil || a.m == nil {
		return ErrCapacity
	}
	return a.m.DemoteOwnedToResidual(n)
}

func (a *Account) DropResidual(n int64) error {
	if a == nil || a.m == nil {
		return ErrCapacity
	}
	return a.m.DropResidual(n)
}

func (a *Account) ReleaseStaging(n int64) error {
	if a == nil || a.m == nil {
		return ErrCapacity
	}
	return a.m.ReleaseStaging(n)
}

func (a *Account) ReleaseReservation(n int64) error {
	if a == nil || a.m == nil {
		return ErrCapacity
	}
	return a.m.ReleaseReservation(n)
}
