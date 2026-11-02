package cluster

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sort"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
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
	Region    causal.Region
}
type ColdDrain struct {
	Operation       string
	Source, Target  causal.Holder
	BaseDigest      [32]byte
	Activity        uint64
	Rows            int
	MaxCombinedRows int
	Pieces          []ColdPiece
	Retirement      *causal.RetirementRecord
	PinConfirmed    bool
	AbortRequested  bool
	Witnessed       bool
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

func coldActivity(tx *bolt.Tx) uint64 {
	raw := tx.Bucket(metaBucket).Get(coldActivityKey)
	if len(raw) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(raw)
}
func noteColdWrite(tx *bolt.Tx) error {
	meta := tx.Bucket(metaBucket)
	if meta.Get(coldDrainKey) == nil && meta.Get(coldPinKey) == nil {
		return nil
	}
	n := coldActivity(tx)
	if n == ^uint64(0) {
		return ErrSequence
	}
	return meta.Put(coldActivityKey, number(n+1))
}
func coldStatus(tx *bolt.Tx) (ColdStatus, error) {
	var out ColdStatus
	out.Activity = coldActivity(tx)
	if raw := tx.Bucket(metaBucket).Get(coldDrainKey); raw != nil {
		out.Drain = &ColdDrain{}
		if err := readJSON(tx.Bucket(metaBucket), coldDrainKey, out.Drain); err != nil {
			return out, err
		}
	}
	if raw := tx.Bucket(metaBucket).Get(coldPinKey); raw != nil {
		out.Pin = &ColdPin{}
		if err := readJSON(tx.Bucket(metaBucket), coldPinKey, out.Pin); err != nil {
			return out, err
		}
	}
	return out, nil
}
func (s *DataStore) ColdStatus() (ColdStatus, error) {
	var out ColdStatus
	err := s.db.View(func(tx *bolt.Tx) error { var err error; out, err = coldStatus(tx); return err })
	return out, err
}
func coldBusy(tx *bolt.Tx) bool {
	meta := tx.Bucket(metaBucket)
	return meta.Get(coldDrainKey) != nil || meta.Get(coldPinKey) != nil
}
func pendingCausal(state CausalState, tx *bolt.Tx) bool {
	if tx.Bucket(stagingBucket).Stats().BucketN > 1 {
		return true
	}
	for _, transfer := range state.Transfers {
		if !transfer.Installed {
			return true
		}
	}
	return false
}
func liveRows(snaps []DataSnapshot) int {
	n := 0
	for _, snap := range snaps {
		for _, r := range snap.Records {
			if !r.Deleted {
				n++
			}
		}
	}
	return n
}

// BeginColdDrain is local, atomic, and does not trust a planner as permission.
// Initially only a pair fold is accepted: removing this vnode gives all its
// current cell and native grants to the same survivor in the supplied view.
func (s *DataStore) BeginColdDrain(operation string, target causal.Holder, maxRows int, maxBytes int64, maxCombinedRows int) (ColdDrain, error) {
	var out ColdDrain
	err := s.db.Update(func(tx *bolt.Tx) error {
		status, err := coldStatus(tx)
		if err != nil {
			return err
		}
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
		if from.Storage != string(tx.Bucket(metaBucket).Get([]byte("storage-id"))) || currentTarget != target {
			return ErrNotOwner
		}
		cell, err := causal.Cell(view, s.node)
		if err != nil {
			return err
		}
		base := view.Digest
		view.Remove(s.node)
		next, err := causal.Cell(view, target.VNode)
		if err != nil {
			return err
		}
		if intersection, ok := cell.Intersect(next); !ok || intersection != cell {
			return ErrNotReady
		}
		authority, err := state.Authority()
		if err != nil {
			return err
		}
		leaves, err := authority.Leaves(causal.Region{})
		if err != nil {
			return err
		}
		out = ColdDrain{Operation: operation, Source: from, Target: target, BaseDigest: base, Activity: status.Activity, MaxCombinedRows: maxCombinedRows}
		var coverage []causal.Region
		for _, token := range leaves {
			grant, err := authority.Grant(token)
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
		if !causal.Covers(cell, coverage) {
			return ErrNotReady
		}
		snaps, err := s.inventoryTx(tx, false, nil, 0)
		if err != nil {
			return err
		}
		out.Rows = liveRows(snaps)
		if maxRows > 0 && out.Rows > maxRows {
			return ErrDataCapacity
		}
		usage, err := storedDataUsage(tx)
		if err != nil {
			return err
		}
		if maxBytes > 0 && usage.Owned > maxBytes {
			return ErrDataCapacity
		}
		sort.Slice(out.Pieces, func(i, j int) bool {
			a, b := out.Pieces[i].Token, out.Pieces[j].Token
			if a.Certificate != b.Certificate {
				return bytes.Compare(a.Certificate[:], b.Certificate[:]) < 0
			}
			return a.Index < b.Index
		})
		return putJSON(tx.Bucket(metaBucket), coldDrainKey, out)
	})
	return out, err
}

// PinColdSurvivor prevents this disk from moving/retiring until its source has
// either aborted or delivered a retirement record. It never blocks its writes.
func (s *DataStore) PinColdSurvivor(operation string, source causal.Holder, incomingRows, maxCombinedRows int) (ColdPin, error) {
	var out ColdPin
	err := s.db.Update(func(tx *bolt.Tx) error {
		status, err := coldStatus(tx)
		if err != nil {
			return err
		}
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
		if !source.Valid() || source.VNode == s.node || operation == "" || incomingRows < 0 || !replica.Current().HasName(s.node) || !replica.Current().HasName(source.VNode) {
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
		if self.Storage != string(tx.Bucket(metaBucket).Get([]byte("storage-id"))) || source != other {
			return ErrNotOwner
		}
		snaps, err := s.inventoryTx(tx, false, nil, 0)
		if err != nil {
			return err
		}
		if maxCombinedRows > 0 && liveRows(snaps)+incomingRows > maxCombinedRows {
			return ErrDataCapacity
		}
		out = ColdPin{operation, source, status.Activity}
		return putJSON(tx.Bucket(metaBucket), coldPinKey, out)
	})
	return out, err
}
func (s *DataStore) ReleaseColdPin(operation string, source causal.Holder) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		status, err := coldStatus(tx)
		if err != nil {
			return err
		}
		if status.Pin == nil || status.Pin.Operation != operation {
			// Another operation may have pinned the survivor after a lost release ACK.
			// The old pin is absent; never remove its successor.
			return nil
		}
		if status.Pin.Source != source {
			return ErrConflict
		}
		return tx.Bucket(metaBucket).Delete(coldPinKey)
	})
}

// AbortColdDrain never revokes an emitted transfer. Finish pending pieces first,
// then discard only the plan; normal reconciliation can use the installed facts.
func (s *DataStore) AbortColdDrain() error {
	return s.db.Update(func(tx *bolt.Tx) error {
		status, err := coldStatus(tx)
		if err != nil || status.Drain == nil {
			return err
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
		return tx.Bucket(metaBucket).Delete(coldDrainKey)
	})
}
func (s *DataStore) PublishColdRetirement() (causal.RetirementRecord, error) {
	var out causal.RetirementRecord
	err := s.db.Update(func(tx *bolt.Tx) error {
		status, err := coldStatus(tx)
		if err != nil {
			return err
		}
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
		if status.Activity != work.Activity || replica.Current().Digest != work.BaseDigest {
			return protocol.ErrColdPlanPreempted
		}
		if pendingCausal(state, tx) {
			return ErrNotReady
		}
		id, ok := replica.Current().IDOf(s.node)
		if !ok {
			return ErrNotReady
		}
		out = causal.RetirementRecord{VNode: protocol.VNodeDescriptor{Name: s.node, ID: id}, From: work.Source, Op: causal.Dot{Actor: work.Source.Storage, Sequence: replica.Frontier()[work.Source.Storage] + 1}, Dependencies: replica.Frontier()}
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
		if err := putJSON(tx.Bucket(metaBucket), causalKey, state); err != nil {
			return err
		}
		return putJSON(tx.Bucket(metaBucket), coldDrainKey, work)
	})
	return out, err
}

// A witness is durable before it releases its pin. Normal anti-entropy carries
// the immutable proof and all surviving placement endpoints; no global vote.
func (s *DataStore) WitnessColdRetirement(operation string, source causal.Holder, record causal.RetirementRecord) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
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
		key := []byte(fmt.Sprintf("cold-witness:%x", causal.Hash(struct {
			Operation string
			Source    causal.Holder
		}{operation, source})))
		digest := record.Digest()
		if receipt := tx.Bucket(metaBucket).Get(key); receipt != nil {
			if !bytes.Equal(receipt, digest[:]) {
				return ErrConflict
			}
			return nil
		}
		if status.Pin == nil || status.Pin.Operation != operation || status.Pin.Source != source {
			return ErrConflict
		}
		if err := tx.Bucket(metaBucket).Put(key, digest[:]); err != nil {
			return err
		}
		return tx.Bucket(metaBucket).Delete(coldPinKey)
	})
}
func (s *DataStore) CompleteColdRetirement() error {
	return s.db.Update(func(tx *bolt.Tx) error {
		status, err := coldStatus(tx)
		if err != nil {
			return err
		}
		if status.Drain == nil || status.Drain.Retirement == nil {
			return ErrNotReady
		}
		status.Drain.Witnessed = true
		return putJSON(tx.Bucket(metaBucket), coldDrainKey, status.Drain)
	})
}

func coldOutgoingAllowed(tx *bolt.Tx, operation string, token causal.Token, target causal.Holder, region causal.Region) error {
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

func (s *DataStore) ConfirmColdPin(pin ColdPin) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		status, err := coldStatus(tx)
		if err != nil {
			return err
		}
		if status.Drain == nil || status.Drain.Operation != pin.Operation || status.Drain.Source != pin.Source {
			return ErrConflict
		}
		status.Drain.PinConfirmed = true
		return putJSON(tx.Bucket(metaBucket), coldDrainKey, status.Drain)
	})
}
func (s *DataStore) RequestColdAbort() error {
	return s.db.Update(func(tx *bolt.Tx) error {
		status, err := coldStatus(tx)
		if err != nil || status.Drain == nil {
			return err
		}
		if status.Drain.Retirement != nil {
			return ErrNotReady
		}
		status.Drain.AbortRequested = true
		return putJSON(tx.Bucket(metaBucket), coldDrainKey, status.Drain)
	})
}
