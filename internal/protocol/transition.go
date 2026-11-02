package protocol

import (
	"fmt"
	"sort"
)

type AddVNodeOp struct {
	VNode VNodeID
	Host  MachineID
}

type MoveVNodeOp struct {
	VNode VNodeID
	From  MachineID
	To    MachineID
}

type ZoneTransferOp struct {
	Zone   ZoneKey
	Parent *ZoneKey
	From   AuthorityHolder
	To     AuthorityHolder
}

type RetireVNodeOp struct {
	VNode VNodeID
	Name  string
}

// TransitionPlan is ADD → MOVE → bottom-up HANDOFF → RETIRE. Data always
// migrate pair-to-pair from current authority directly to the final holder
// under the desired topology. Intermediate geometries are not followed.
type TransitionPlan struct {
	Region     Prefix
	BaseDigest [32]byte
	HotEpoch   uint64

	Add       []AddVNodeOp
	Move      []MoveVNodeOp
	Transfers []ZoneTransferOp
	Retire    []RetireVNodeOp
}

// BuildTransition compiles a desired geometry/placement into primitive actions.
func BuildTransition(current *View, currentHosts map[VNodeID]MachineID, desired DesiredTopology, zones []ZoneStats, authorities map[Key]AuthorityHolder) (TransitionPlan, error) {
	if current == nil {
		return TransitionPlan{}, fmt.Errorf("nil view")
	}
	targetView, err := desired.view()
	if err != nil {
		return TransitionPlan{}, err
	}
	out := TransitionPlan{Region: desired.Region, BaseDigest: desired.BaseDigest, HotEpoch: desired.HotEpoch}

	currentSet := make(map[VNodeID]struct{}, current.Len())
	for _, d := range current.Active {
		currentSet[d.ID] = struct{}{}
	}
	desiredSet := make(map[VNodeID]struct{}, len(desired.VNodes))
	for _, v := range desired.VNodes {
		desiredSet[v] = struct{}{}
		host, ok := desired.Hosts[v]
		if !ok {
			return TransitionPlan{}, fmt.Errorf("desired vnode %s has no host", EncodeName(v))
		}
		if _, exists := currentSet[v]; !exists {
			out.Add = append(out.Add, AddVNodeOp{VNode: v, Host: host})
		} else if currentHosts[v] != host {
			out.Move = append(out.Move, MoveVNodeOp{VNode: v, From: currentHosts[v], To: host})
		}
	}
	for _, d := range current.Active {
		if _, keep := desiredSet[d.ID]; !keep {
			out.Retire = append(out.Retire, RetireVNodeOp{VNode: d.ID, Name: d.Name})
		}
	}

	transfers := make([]ZoneTransferOp, 0)
	for _, z := range zones {
		zk := z.Zone
		if zk.ID.IsZero() {
			zk.ID = z.ID()
		}
		targetVNode := targetView.Owner(zk.ID)
		targetHost := desired.Hosts[targetVNode]
		target := AuthorityHolder{VNode: targetVNode, Machine: targetHost}
		currentAuthority, ok := authorities[zk.Key()]
		if !ok {
			return TransitionPlan{}, fmt.Errorf("missing authority for zone %s", EncodeName(zk.ID))
		}
		if currentAuthority != target {
			op := ZoneTransferOp{Zone: zk, From: currentAuthority, To: target}
			if parent, ok := zk.Parent(); ok {
				p := parent
				op.Parent = &p
			}
			transfers = append(transfers, op)
		}
	}
	out.Transfers = orderBottomUp(transfers)

	sort.Slice(out.Add, func(i, j int) bool { return lessID(out.Add[i].VNode, out.Add[j].VNode) })
	sort.Slice(out.Move, func(i, j int) bool { return lessID(out.Move[i].VNode, out.Move[j].VNode) })
	sort.Slice(out.Retire, func(i, j int) bool { return lessID(out.Retire[i].VNode, out.Retire[j].VNode) })
	return out, nil
}

func orderBottomUp(in []ZoneTransferOp) []ZoneTransferOp {
	out := append([]ZoneTransferOp(nil), in...)
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i].Zone, out[j].Zone
		if a.Depth() != b.Depth() {
			return a.Depth() > b.Depth()
		}
		if a.Collection != b.Collection {
			return a.Collection < b.Collection
		}
		return a.Location < b.Location
	})
	return out
}

// AuthoritySet returns zones whose current write authority vnode is W.
func AuthoritySet(vnode VNodeID, authorities map[Key]AuthorityHolder) []Key {
	out := make([]Key, 0)
	for z, a := range authorities {
		if a.VNode == vnode {
			out = append(out, z)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Collection != out[j].Collection {
			return out[i].Collection < out[j].Collection
		}
		return out[i].Location < out[j].Location
	})
	return out
}

// CanRetire is true only when AuthoritySet(W) is empty.
func CanRetire(vnode VNodeID, authorities map[Key]AuthorityHolder) bool {
	return len(AuthoritySet(vnode, authorities)) == 0
}
