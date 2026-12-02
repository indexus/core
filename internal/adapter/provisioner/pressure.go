package provisioner

import (
	"log/slog"
	"time"

	"github.com/indexus/go-indexus-core/internal/autoscale"
)

// One scale decision per machine, not per vnode (HOST-RELIEF-1), sized to the
// machine's excess when HostReliefTarget is set (HOST-RELIEF-2).
//
// A vnode asks with reason "host_pressure" when what fires is the CPU or the
// memory of its machine, not its own load. Every vnode of that machine sees
// the same pressure and asks too: answering each would start one receiver,
// and one more copy, per vnode. The first admitted request owns the relief
// of its machine; while that relief is in flight the others are answered as
// already handled, with the success shape of a target asked twice.

// reasonHostPressure is the reason of a request fired by the machine.
const reasonHostPressure = "host_pressure"

// reliefWait is how long a relief that found no destination yet stays with
// its owner between two of its requests. After reliefWait without renewal, another vnode of the machine may take over.
const reliefWait = placementMemory

// hostRelief is the host-pressure spawn in flight for one donor machine.
type hostRelief struct {
	rate     float64   // holder arrivals/s when the owner asked
	unplaced bool      // hook confirmed a single launch was never dispatched
	owner    string    // the vnode whose request carries it
	asking   bool      // that request is being served now
	placed   bool      // its receiver was started
	at       time.Time // the last answer to the owner
	dest     string    // the receiver's machine, once decided
}

// active reports the relief still in flight: asked, waiting for a machine to
// boot, or its receiver still joining. A receiver counts as joining for
// placementMemory before its agent shows it, then for as long as the facts
// say its machine receives, at most targetPatience.
func (r *hostRelief) active(now time.Time, machines []autoscale.MachineFacts) bool {
	age := now.Sub(r.at)
	switch {
	case r.asking:
		return true
	case !r.placed:
		return age < reliefWait
	case age < placementMemory:
		return true
	}
	return age < targetPatience && receiving(machines, r.dest)
}

// receiving reports that the facts show a vnode still joining on machine.
func receiving(machines []autoscale.MachineFacts, machine string) bool {
	for _, m := range machines {
		if m.Machine == machine {
			return m.Receiving > 0
		}
	}
	return false
}

// pressureDonor is the machine of a host-pressure requester, with the facts
// it was read from. It is "" for any other reason, without a facts hook, or
// when no agent reports the requester: the request then keeps the behaviour
// of a request by vnode.
func (s *Server) pressureDonor(req scaleReq) (string, []autoscale.MachineFacts) {
	if req.Reason != reasonHostPressure || req.RequesterID == "" || !s.localMode() {
		return "", nil
	}
	dir := s.LocalDir
	if dir == "" {
		dir = "ops/local"
	}
	machines := s.machineFacts(dir)
	return autoscale.MachineOf(machines, req.RequesterID), machines
}

// reliefsLocked are the reliefs of donor still in flight, the oldest first.
// Those no longer active are forgotten.
func (s *Server) reliefsLocked(donor string, machines []autoscale.MachineFacts, now time.Time) []*hostRelief {
	if s.relief == nil {
		s.relief = map[string]*hostRelief{}
	}
	var live []*hostRelief
	if r := s.relief[donor]; r != nil {
		live = append(live, r)
	}
	live = append(live, s.reliefMore[donor]...)
	kept := live[:0]
	for _, r := range live {
		if r.active(now, machines) {
			kept = append(kept, r)
		}
	}
	delete(s.relief, donor)
	delete(s.reliefMore, donor)
	if len(kept) > 0 {
		s.relief[donor] = kept[0]
		if len(kept) > 1 {
			if s.reliefMore == nil {
				s.reliefMore = map[string][]*hostRelief{}
			}
			s.reliefMore[donor] = append([]*hostRelief(nil), kept[1:]...)
		}
	}
	return kept
}

// reliefSlotLocked is the relief req takes over: its own, or one still
// waiting for a machine that a hotter requester may carry. nil: none.
func reliefSlotLocked(live []*hostRelief, req scaleReq) *hostRelief {
	for _, r := range live {
		if r.owner == req.RequesterID {
			return r
		}
	}
	for _, r := range live {
		if !r.placed && !r.asking && r.unplaced && req.WriteRate > r.rate {
			return r
		}
	}
	return nil
}

// reliefWanted is how many reliefs donor may have in flight at once: one
// (HOST-RELIEF-1), or with HostReliefTarget what brings it back to its target,
// each piece being half of the requester's writes (HOST-RELIEF-2).
func (s *Server) reliefWanted(req scaleReq, donor string, machines []autoscale.MachineFacts, now time.Time) int {
	for _, m := range machines {
		if m.Machine == donor && s.isControl(donor) {
			// CTRL-HOST-1: the control machine sheds every vnode it holds.
			return autoscale.ControlReliefPieces(m)
		}
	}
	if s.HostReliefTarget <= 0 {
		return 1
	}
	for _, m := range machines {
		if m.Machine == donor {
			return autoscale.ReliefPieces(m, s.HostReliefTarget, req.WriteRate/2, now)
		}
	}
	return 1
}

// coalescedLocked reports that donor's relief is already in flight and that
// req must start nothing. The owner of a relief still waiting for a machine
// is let through: its request is the one being retried. Another vnode of a
// machine whose excess needs more pieces than it has in flight is let
// through too (HOST-RELIEF-2).
func (s *Server) coalescedLocked(req scaleReq, donor string, machines []autoscale.MachineFacts, now time.Time) bool {
	live := s.reliefsLocked(donor, machines, now)
	if len(live) == 0 {
		return false
	}
	if r := reliefSlotLocked(live, req); r != nil && !r.placed && !r.asking &&
		(r.owner == req.RequesterID || r.unplaced && req.WriteRate > r.rate) {
		return false
	}
	owns := false
	for _, r := range live {
		owns = owns || r.owner == req.RequesterID
	}
	if !owns && len(live) < s.reliefWanted(req, donor, machines, now) {
		return false
	}
	r := live[0]
	if s.placementDecided == nil {
		s.placementDecided, s.placementApplied = map[string]int{}, map[string]int{}
	}
	s.placementDecided["host_coalesced"]++
	transfers := -1 // not said
	if req.TransfersInFlight != nil {
		transfers = *req.TransfersInFlight
	}
	slog.Info("host pressure already handled", "machine", donor, "requester", req.RequesterID,
		"owner", r.owner, "receiver_machine", r.dest, "transfers_in_flight", transfers)
	return true
}

// holdReliefLocked records req as carrying a relief of donor: the one it
// takes over, or a new one.
func (s *Server) holdReliefLocked(donor string, req scaleReq, machines []autoscale.MachineFacts) {
	now := time.Now()
	fresh := &hostRelief{owner: req.RequesterID, rate: req.WriteRate, asking: true, at: now}
	live := s.reliefsLocked(donor, machines, now)
	if r := reliefSlotLocked(live, req); r != nil {
		*r = *fresh
		return
	}
	if len(live) == 0 {
		s.relief[donor] = fresh
		return
	}
	if s.reliefMore == nil {
		s.reliefMore = map[string][]*hostRelief{}
	}
	s.reliefMore[donor] = append(s.reliefMore[donor], fresh)
}

// reliefOfLocked is the relief of donor carried by owner, or nil.
func (s *Server) reliefOfLocked(donor, owner string) *hostRelief {
	if r := s.relief[donor]; r != nil && r.owner == owner {
		return r
	}
	for _, r := range s.reliefMore[donor] {
		if r.owner == owner {
			return r
		}
	}
	return nil
}
