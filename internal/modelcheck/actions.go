package modelcheck

import (
	"fmt"

	protocol "github.com/indexus/go-indexus-core/internal/protocol"
)

type Action uint8

const (
	ActWrite Action = iota
	ActReserve
	ActSnapshot
	ActMirror
	ActFreeze
	ActAckF
	ActPersistIntent
	ActCAS
	ActPromote
	ActDemoteDonor
	ActDrop
	ActAbort
	ActCrashDonor
	ActRestart
	ActStaleForward
	ActMaterialize
	ActParkReplay
)

func (a Action) String() string {
	return [...]string{
		"write", "reserve", "snapshot", "mirror", "freeze", "ackF",
		"intent", "cas", "promote", "demote", "drop", "abort",
		"crash", "restart", "forward", "materialize", "replay",
	}[a]
}

func (w *World) Enabled() []Action {
	if w.Crashed {
		return []Action{ActRestart}
	}
	out := []Action{}
	if w.Seq < 2 {
		out = append(out, ActWrite)
	}
	if w.ForwardHops < 2 {
		out = append(out, ActStaleForward)
	}
	if w.Crashes == 0 && w.Phase != PhaseIdle && w.Phase != PhaseAborted && w.Phase != PhasePromoted {
		out = append(out, ActCrashDonor)
	}
	switch w.Phase {
	case PhaseIdle:
		out = append(out, ActReserve, ActAbort)
	case PhaseReserved:
		out = append(out, ActSnapshot, ActAbort)
	case PhaseSnapshot:
		out = append(out, ActMirror, ActFreeze, ActMaterialize, ActAbort)
	case PhaseMirroring:
		out = append(out, ActMirror, ActFreeze, ActAbort)
	case PhaseFrozen:
		out = append(out, ActAckF)
	case PhaseAckedF:
		out = append(out, ActPersistIntent)
	case PhaseIntentPending:
		out = append(out, ActCAS)
	case PhaseCommitted:
		out = append(out, ActPromote, ActDemoteDonor)
	case PhasePromoted:
		if !w.DropDone {
			out = append(out, ActDrop, ActParkReplay)
		}
	case PhaseAborted:
		if w.M2.Reserved > 0 || w.M2.Staging > 0 {
			out = append(out, ActAbort) // drain reservation
		}
	}
	return out
}

func (w *World) Apply(a Action) error {
	switch a {
	case ActWrite:
		w.Seq++
		op := fmt.Sprintf("w%d", w.Seq)
		if w.Frozen {
			if _, ok := w.Durable.OpIDs[op]; ok {
				return nil
			}
			w.Durable.OpIDs[op] = struct{}{}
			w.Writes[op] = Write{OpID: op, Zone: w.Zones[0], Park: true}
			return nil
		}
		if w.Durable.Acked == nil {
			w.Durable.Acked = map[string]struct{}{}
		}
		w.Durable.Acked[op] = struct{}{}
		w.Writes[op] = Write{OpID: op, Zone: w.Zones[0], Acked: true}
		return nil
	case ActReserve:
		if w.M2.Physical()+w.Load > w.M2.C {
			return fmt.Errorf("capacity")
		}
		w.M2.Reserved += w.Load
		w.Durable.Reserved = w.M2.Reserved
		w.Phase = PhaseReserved
		return nil
	case ActSnapshot:
		if err := w.Pipeline.BeginSnapshot(1); err != nil {
			return err
		}
		w.Phase = PhaseSnapshot
		return nil
	case ActMirror:
		seq := w.Pipeline.SnapshotSeq + 1
		if w.Pipeline.AppliedSeq != 0 {
			seq = w.Pipeline.AppliedSeq + 1
		}
		if err := w.Pipeline.MirrorApply(seq); err != nil {
			return nil
		}
		w.Phase = PhaseMirroring
		return nil
	case ActFreeze:
		if err := w.Pipeline.Converge(); err != nil {
			return err
		}
		f := w.Pipeline.AppliedSeq
		if f < w.Pipeline.SnapshotSeq {
			f = w.Pipeline.SnapshotSeq
		}
		if err := w.Pipeline.Freeze(f); err != nil {
			return err
		}
		w.Frozen = true
		w.Durable.FreezeF = f
		w.Phase = PhaseFrozen
		return nil
	case ActAckF:
		if err := w.Pipeline.ReceiverAck(w.Pipeline.FreezeSeq); err != nil {
			return err
		}
		w.Phase = PhaseAckedF
		return nil
	case ActPersistIntent:
		delta := protocol.Delta{
			BaseDigest: w.Store.Current().Digest,
			Add:        []protocol.VNodeDescriptor{{ID: w.Join, Name: "J"}},
		}
		intent := protocol.Intent{Component: "c1", BaseDigest: delta.BaseDigest, Delta: delta}
		w.Durable.Intent = &intent
		w.Durable.Status = protocol.IntentPending
		w.Phase = PhaseIntentPending
		return nil
	case ActCAS:
		st, err := protocol.ResolveIntent(w.Store, *w.Durable.Intent)
		if err != nil {
			return err
		}
		w.Durable.Status = st
		w.Durable.View = cloneView(w.Store.Current())
		w.Phase = PhaseCommitted
		w.VolatileThinksDonorOwner = true // memory not yet updated — crash window
		return nil
	case ActPromote:
		if w.M2.Reserved > 0 {
			w.M2.Staging += w.M2.Reserved
			w.M2.Reserved = 0
		}
		if w.M2.Staging > 0 {
			w.M2.Owned += w.M2.Staging
			w.M2.Staging = 0
		}
		w.Durable.Reserved, w.Durable.Staging = 0, 0
		w.Phase = PhasePromoted
		w.VolatileThinksDonorOwner = false
		w.Pressure -= 25
		if w.Pressure < 0 {
			w.Pressure = 0
		}
		w.Planning = false
		return nil
	case ActDemoteDonor:
		if w.M1.Owned >= w.Load {
			w.M1.Owned -= w.Load
			w.M1.Residual += w.Load
		}
		w.Durable.Residual = w.M1.Residual
		w.Phase = PhasePromoted
		return nil
	case ActDrop:
		if w.M1.Residual >= w.Load {
			w.M1.Residual -= w.Load
		} else {
			w.M1.Residual = 0
		}
		w.Durable.Residual = w.M1.Residual
		w.DropDone = true
		w.Frozen = false
		return nil
	case ActAbort:
		if w.Durable.Status == protocol.IntentPending || w.Phase >= PhaseIntentPending {
			return protocol.ErrIntentSealed
		}
		w.Pipeline.Abort()
		if w.M2.Reserved > 0 {
			w.M2.Reserved = 0
		}
		if w.M2.Staging > 0 {
			w.M2.Staging = 0
		}
		w.Durable.Reserved, w.Durable.Staging = 0, 0
		w.Frozen = false
		w.Phase = PhaseAborted
		w.Planning = false
		return nil
	case ActCrashDonor:
		w.Crashed = true
		w.Crashes++
		w.VolatileThinksDonorOwner = true
		w.Pipeline = &protocol.ZoneHandoff{Zone: w.Pipeline.Zone}
		return nil
	case ActRestart:
		return w.restart()
	case ActStaleForward:
		w.ForwardHops++
		if w.ForwardHops > protocol.MaxForwardHops {
			w.ForwardHops = 0
			return protocol.ErrHopLimit
		}
		_ = protocol.RoleFromView(w.Store.Current(), w.Zones[0], w.Donor)
		return nil
	case ActMaterialize:
		if w.Frozen {
			return nil
		}
		return nil
	case ActParkReplay:
		for op, wr := range w.Writes {
			if !wr.Park {
				continue
			}
			if _, dup := w.Durable.OpIDs[op]; dup && wr.Acked {
				continue
			}
			w.Durable.Acked[op] = struct{}{}
			wr.Acked = true
			wr.Park = false
			w.Writes[op] = wr
		}
		w.Frozen = false
		return nil
	}
	return fmt.Errorf("unknown action")
}

func (w *World) restart() error {
	w.Crashed = false
	view := w.Durable.View
	if view == nil {
		view = protocol.NewView(1)
		_ = view.Add("D", w.Donor)
	}
	w.Store = protocol.NewTopologyStore(cloneView(view))
	w.VolatileThinksDonorOwner = false
	if w.Durable.Status == protocol.IntentNone {
		w.M2.Reserved, w.M2.Staging = 0, 0
		w.Durable.Reserved, w.Durable.Staging = 0, 0
		w.Frozen = false
		if w.Phase != PhaseAborted {
			w.Phase = PhaseIdle
		}
		return nil
	}
	if w.Durable.Status == protocol.IntentPending && w.Durable.Intent != nil {
		st, err := protocol.ResolveIntent(w.Store, *w.Durable.Intent)
		if err != nil {
			return err
		}
		w.Durable.Status = st
		w.Durable.View = cloneView(w.Store.Current())
	}
	if w.Durable.Status == protocol.IntentCommitted {
		w.Store = protocol.NewTopologyStore(cloneView(w.Durable.View))
		w.Phase = PhaseCommitted
		z0 := w.Zones[0]
		if protocol.RoleFromView(w.Store.Current(), z0, w.Donor) == protocol.RoleActiveOwner {
			return fmt.Errorf("restart used volatile donor role against topology")
		}
		if protocol.RoleFromView(w.Store.Current(), z0, w.Join) != protocol.RoleActiveOwner {
			return fmt.Errorf("join missing from recovered topology")
		}
	}
	return nil
}
