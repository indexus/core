package storage

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/indexus/go-indexus-core/internal/tree"
	"sort"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

var coldDrainKey = []byte("cold-drain-v1")
var coldPinKey = []byte("cold-pin-v1")
var coldActivityKey = []byte("cold-activity-v1")

// ColdDrain seals intake while ordinary writes retain their existing authority.
// Each piece consumes an entire native token into a stable pinned survivor.
// The source remains a forwarding endpoint after logical retirement.
type ColdPiece struct {
	Operation string
	Token     causal.Token
	Region    tree.Region
}
type ColdDrain struct {
	Operation      string
	Source, Target causal.Holder
	BaseDigest     [32]byte
	Activity       uint64
	// COLD-2: owned bytes at admission, the survivor's admission fraction and
	// the writes tolerated before a new piece starts.
	Bytes               int64
	MaxCombinedFraction float64
	HeatBudget          uint64
	Pieces              []ColdPiece
	Retirement          *causal.RetirementRecord
	PinConfirmed        bool
	AbortRequested      bool
	Witnessed           bool
}
type ColdPin struct {
	Operation string
	Source    causal.Holder
	Activity  uint64
}
type ColdStatus struct {
	Drain    *ColdDrain
	Pin      *ColdPin
	Activity uint64
}

func coldActivity(tx *Tx) uint64 {
	return tx.number8(meta(coldActivityKey))
}
func noteColdWrite(tx *Tx) error {
	if !coldBusy(tx) {
		return nil
	}
	n := coldActivity(tx)
	if n == ^uint64(0) {
		return ErrSequence
	}
	return tx.put(meta(coldActivityKey), number(n+1))
}
func coldStatus(tx *Tx) (ColdStatus, error) {
	out := ColdStatus{Activity: coldActivity(tx)}
	if raw := tx.value(meta(coldDrainKey)); raw != nil {
		out.Drain = &ColdDrain{}
		if err := json.Unmarshal(raw, out.Drain); err != nil {
			return out, err
		}
	}
	if raw := tx.value(meta(coldPinKey)); raw != nil {
		out.Pin = &ColdPin{}
		if err := json.Unmarshal(raw, out.Pin); err != nil {
			return out, err
		}
	}
	return out, nil
}
func (s *Store) ColdStatus() (ColdStatus, error) { return read(s, coldStatus) }

// updateCold is update with the cold status it reads first.
func (s *Store) updateCold(fn func(*Tx, ColdStatus) error) error {
	return s.update(func(tx *Tx) error {
		status, err := coldStatus(tx)
		if err != nil {
			return err
		}
		return fn(tx, status)
	})
}
func coldBusy(tx *Tx) bool {
	return tx.value(meta(coldDrainKey)) != nil || tx.value(meta(coldPinKey)) != nil
}
func pendingCausal(state CausalState, tx *Tx) bool {
	for _, session := range stagingSessions(tx) {
		// The staged copies of an installed transfer wait for compactStaging:
		// nothing is pending in them.
		if !isShadow(session) && !isFallback(session) && !state.Transfers[session].Installed {
			return true
		}
	}
	return !allInstalled(state)
}

// ColdLimits bounds one fold. Admission reads the O(1) byte counters only.
type ColdLimits struct {
	// MaxCombinedFraction admits a fold only if the survivor's owned bytes
	// plus the source's stay under this share of the survivor's capacity.
	MaxCombinedFraction float64
	HeatBudget          uint64
}

// ColdOffer is what a survivor checks before it pins.
type ColdOffer struct {
	Bytes               int64
	MaxCombinedFraction float64
	// Items the source owns; MaxItems, when positive, bounds the survivor's
	// items after the fold (REM-124).
	Items, MaxItems int64
}

// BeginColdDrain is local, atomic, and does not trust a planner as permission.
// Initially only a pair fold is accepted: removing this vnode gives all its
// current cell and native grants to the same survivor in the supplied view.
func (s *Store) BeginColdDrain(operation string, target causal.Holder, limits ColdLimits) (ColdDrain, error) {
	var out ColdDrain
	err := s.updateCold(func(tx *Tx, status ColdStatus) error {
		if status.Drain != nil {
			if status.Drain.Operation != operation || status.Drain.Target != target {
				return ErrConflict
			}
			out = *status.Drain
			return nil
		}
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		if operation == "" || !target.Valid() || target.VNode == s.node || state.Root.Name == s.node {
			return ErrConflict
		}
		if status.Pin != nil || state.Moving != nil || pendingCausal(state, tx) {
			return ErrNotReady
		}
		replica, err := state.Replica()
		if err != nil {
			return err
		}
		view := replica.Current()
		if !view.HasName(s.node) || !view.HasName(target.VNode) {
			return ErrNotReady
		}
		from, _, err := replica.Placement(s.node)
		if err != nil {
			return err
		}
		currentTarget, _, err := replica.Placement(target.VNode)
		if err != nil {
			return err
		}
		if from.Storage != storageID(tx) || currentTarget != target {
			return ErrNotOwner
		}
		cell, err := tree.Cell(view, s.node)
		if err != nil {
			return err
		}
		base := view.Digest
		view.Remove(s.node)
		next, err := tree.Cell(view, target.VNode)
		if err != nil {
			return err
		}
		if intersection, ok := cell.Intersect(next); !ok || intersection != cell {
			return ErrNotReady
		}
		leaves, err := replica.Leaves(tree.Region{})
		if err != nil {
			return err
		}
		out = ColdDrain{Operation: operation, Source: from, Target: target, BaseDigest: base, Activity: status.Activity, MaxCombinedFraction: limits.MaxCombinedFraction, HeatBudget: limits.HeatBudget}
		var coverage []tree.Region
		for _, token := range leaves {
			grant, err := replica.Grant(token)
			if err != nil {
				return err
			}
			if grant.Holder != from {
				continue
			}
			if !installedToken(state, token) {
				return ErrNotReady
			}
			if intersection, ok := grant.Region.Intersect(next); !ok || intersection != grant.Region {
				return ErrNotReady
			}
			op := fmt.Sprintf("cold-piece:%x", causal.Hash(struct {
				Operation string
				Token     causal.Token
				Target    causal.Holder
			}{operation, token, target}))
			out.Pieces = append(out.Pieces, ColdPiece{op, token, grant.Region})
			coverage = append(coverage, grant.Region)
		}
		if !tree.CoversRegions(cell, coverage) {
			return ErrNotReady
		}
		usage, err := s.storedDataUsage(tx)
		if err != nil {
			return err
		}
		out.Bytes = usage.Owned
		sort.Slice(out.Pieces, func(i, j int) bool {
			a, b := out.Pieces[i].Token, out.Pieces[j].Token
			if a.Certificate != b.Certificate {
				return bytes.Compare(a.Certificate[:], b.Certificate[:]) < 0
			}
			return a.Index < b.Index
		})
		return tx.putJSON(meta(coldDrainKey), out)
	})
	return out, err
}

// PinColdSurvivor prevents this disk from moving/retiring until its source has
// either aborted or delivered a retirement record. It never blocks its writes.
func (s *Store) PinColdSurvivor(operation string, source causal.Holder, offer ColdOffer) (ColdPin, error) {
	var out ColdPin
	var items int64
	if offer.MaxItems > 0 {
		totals, err := s.PlanningTotals()
		if err != nil {
			return out, err
		}
		items = totals.Items
	}
	err := s.updateCold(func(tx *Tx, status ColdStatus) error {
		if status.Pin != nil {
			if status.Pin.Operation != operation || status.Pin.Source != source {
				return ErrConflict
			}
			out = *status.Pin
			return nil
		}
		if status.Drain != nil {
			return ErrNotReady
		}
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		if state.Moving != nil || pendingCausal(state, tx) {
			return ErrNotReady
		}
		replica, err := state.Replica()
		if err != nil {
			return err
		}
		if !source.Valid() || source.VNode == s.node || operation == "" || offer.Bytes < 0 || !replica.Current().HasName(s.node) || !replica.Current().HasName(source.VNode) {
			return ErrNotReady
		}
		self, _, err := replica.Placement(s.node)
		if err != nil {
			return err
		}
		other, _, err := replica.Placement(source.VNode)
		if err != nil {
			return err
		}
		if self.Storage != storageID(tx) || source != other {
			return ErrNotOwner
		}
		if offer.MaxCombinedFraction > 0 {
			usage, err := s.storedDataUsage(tx)
			if err != nil {
				return err
			}
			// COLD-2 hysteresis: a split fires near 90% of capacity, so a
			// fold must leave the survivor far below it.
			if float64(usage.Owned+offer.Bytes) > offer.MaxCombinedFraction*float64(s.capacity) {
				return ErrDataCapacity
			}
		}
		// REM-124: a survivor over the item threshold would split again at
		// once, moving back what the fold just moved.
		if offer.MaxItems > 0 && items+offer.Items > offer.MaxItems {
			return ErrDataCapacity
		}
		out = ColdPin{operation, source, status.Activity}
		return tx.putJSON(meta(coldPinKey), out)
	})
	return out, err
}
func (s *Store) ReleaseColdPin(operation string, source causal.Holder) error {
	return s.updateCold(func(tx *Tx, status ColdStatus) error {
		if status.Pin == nil || status.Pin.Operation != operation {
			// Another operation may have pinned the survivor after a lost release ACK.
			// The old pin is absent; never remove its successor.
			return nil
		}
		if status.Pin.Source != source {
			return ErrConflict
		}
		return tx.del(meta(coldPinKey))
	})
}

// AbortColdDrain never revokes an emitted transfer. Finish pending pieces first,
// then discard only the plan; normal reconciliation can use the installed facts.
func (s *Store) AbortColdDrain() error {
	return s.updateCold(func(tx *Tx, status ColdStatus) error {
		if status.Drain == nil {
			return nil
		}
		if status.Drain.Retirement != nil {
			return ErrNotReady
		}
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		for _, piece := range status.Drain.Pieces {
			if tr, ok := state.Transfers[piece.Operation]; ok && !tr.Installed {
				return ErrNotReady
			}
		}
		return tx.del(meta(coldDrainKey))
	})
}
func (s *Store) PublishColdRetirement() (causal.RetirementRecord, error) {
	var out causal.RetirementRecord
	err := s.updateCold(func(tx *Tx, status ColdStatus) error {
		if status.Drain == nil {
			return ErrNotReady
		}
		work := status.Drain
		if work.Retirement != nil {
			out = *work.Retirement
			return nil
		}
		if !work.PinConfirmed {
			return ErrNotReady
		}
		if work.AbortRequested {
			return protocol.ErrColdPlanPreempted
		}
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		replica, err := state.Replica()
		if err != nil {
			return err
		}
		// Every piece is installed by now (checked below): heat no longer
		// preempts, since aborting would only send the data back (COLD-2).
		if replica.Current().Digest != work.BaseDigest {
			return protocol.ErrColdPlanPreempted
		}
		if pendingCausal(state, tx) {
			return ErrNotReady
		}
		id, ok := replica.Current().IDOf(s.node)
		if !ok {
			return ErrNotReady
		}
		out = causal.RetirementRecord{VNode: tree.VNodeDescriptor{Name: s.node, ID: id}, From: work.Source, Op: causal.Dot{Actor: work.Source.Storage, Sequence: replica.Frontier()[work.Source.Storage] + 1}, Dependencies: replica.Frontier()}
		for _, piece := range work.Pieces {
			transfer, ok := state.Transfers[piece.Operation]
			if !ok || !transfer.Installed || !transfer.Emitted || len(transfer.Certificate.Outputs) != 1 || transfer.Certificate.Outputs[0].Holder != work.Target {
				return ErrNotReady
			}
			out.Proof = append(out.Proof, causal.Token{Certificate: transfer.Certificate.Digest(), Index: 0})
		}
		if err := replica.Merge(causal.TopologyDelta{Retirements: []causal.RetirementRecord{out}}); err != nil {
			return err
		}
		if !replica.IsRetired(s.node) {
			return ErrNotReady
		}
		state.Delta = replica.DeltaSince(nil)
		work.Retirement = &out
		if err := writeCausal(tx, state); err != nil {
			return err
		}
		return tx.putJSON(meta(coldDrainKey), work)
	})
	return out, err
}

// A witness is durable before it releases its pin. Normal anti-entropy carries
// the immutable proof and all surviving placement endpoints; no global vote.
func (s *Store) WitnessColdRetirement(operation string, source causal.Holder, record causal.RetirementRecord) error {
	return s.updateCausal(func(tx *Tx, state CausalState) error {
		replica, err := state.Replica()
		if err != nil {
			return err
		}
		if source != record.From || !replica.IsRetired(source.VNode) {
			return ErrNotReady
		}
		found := false
		for _, r := range state.Delta.Retirements {
			if r.Digest() == record.Digest() {
				found = true
			}
		}
		if !found {
			return ErrConflict
		}
		status, err := coldStatus(tx)
		if err != nil {
			return err
		}
		witness := meta([]byte(fmt.Sprintf("cold-witness:%x", causal.Hash(struct {
			Operation string
			Source    causal.Holder
		}{operation, source}))))
		digest := record.Digest()
		if receipt := tx.value(witness); receipt != nil {
			if !bytes.Equal(receipt, digest[:]) {
				return ErrConflict
			}
			return nil
		}
		if status.Pin == nil || status.Pin.Operation != operation || status.Pin.Source != source {
			return ErrConflict
		}
		if err := tx.put(witness, digest[:]); err != nil {
			return err
		}
		return tx.del(meta(coldPinKey))
	})
}
func (s *Store) CompleteColdRetirement() error {
	return s.updateCold(func(tx *Tx, status ColdStatus) error {
		if status.Drain == nil || status.Drain.Retirement == nil {
			return ErrNotReady
		}
		status.Drain.Witnessed = true
		return tx.putJSON(meta(coldDrainKey), status.Drain)
	})
}

func coldOutgoingAllowed(tx *Tx, operation string, token causal.Token, target causal.Holder, region tree.Region) error {
	status, err := coldStatus(tx)
	if err != nil {
		return err
	}
	if status.Drain == nil {
		return nil
	}
	for _, piece := range status.Drain.Pieces {
		if piece.Operation == operation && piece.Token == token && piece.Region == region && status.Drain.Target == target {
			return nil
		}
	}
	return ErrNotReady
}

func (s *Store) ConfirmColdPin(pin ColdPin) error {
	return s.updateCold(func(tx *Tx, status ColdStatus) error {
		if status.Drain == nil || status.Drain.Operation != pin.Operation || status.Drain.Source != pin.Source {
			return ErrConflict
		}
		status.Drain.PinConfirmed = true
		return tx.putJSON(meta(coldDrainKey), status.Drain)
	})
}
func (s *Store) RequestColdAbort() error {
	return s.updateCold(func(tx *Tx, status ColdStatus) error {
		if status.Drain == nil {
			return nil
		}
		if status.Drain.Retirement != nil {
			return ErrNotReady
		}
		status.Drain.AbortRequested = true
		return tx.putJSON(meta(coldDrainKey), status.Drain)
	})
}
