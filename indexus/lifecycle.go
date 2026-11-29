package indexus

import "time"

func (n *Node) ClientReady() bool {
	return n != nil && n.mesh != nil && n.topologyView().HasName(n.Name())
}

// Joining reports that the vnode is still acquiring its cell: it is receiving
// transfers, which its machine pays for. The process sets it around the join.
func (n *Node) Joining() bool { return n != nil && n.joining.Load() }

// SetJoining records whether the initial join is still running.
func (n *Node) SetJoining(joining bool) {
	if !joining && n.Joining() && n.mesh != nil {
		// Publish the end of the join only after the new cold window starts.
		n.mesh.cool.reset(time.Now(), n.mesh.writes.Load())
	}
	n.joining.Store(joining)
}

// HoldMaintenance keeps, while held, the safe background jobs from starting
// work that changes rights: Observe's refresh on a new peer (sync, resume,
// rebalance) and the cold fold scheduled after a summary reconcile. The
// worker holds it from StartSafe to Start, while the first join attempt runs.
func (n *Node) HoldMaintenance(held bool) { n.maintenanceHeld.Store(held) }

// HoldColdFolds keeps, while held, this vnode from starting a new cold fold.
// A fold already recorded still runs to its end: Service.Resume owns it. An
// experiment holds folds to audit a loaded cluster before it contracts.
func (n *Node) HoldColdFolds(held bool) { n.coldFoldsHeld.Store(held) }

// ColdFoldsHeld reports whether HoldColdFolds is in effect.
func (n *Node) ColdFoldsHeld() bool { return n != nil && n.coldFoldsHeld.Load() }
