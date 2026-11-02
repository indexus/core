package cluster

import (
	"context"
	"errors"
	"fmt"

	"github.com/indexus/go-indexus-core/internal/protocol"
)

type AuthorityClient interface {
	Read(context.Context) (*State, error)
	Execute(context.Context, Command) (*State, error)
}
type DataRequest struct {
	Snapshots   []DataSnapshot
	Seals       []ZoneSeal
	Generation  uint64
	RequestID   string
	Record      *Record
	Cluster     string
	Operation   string
	Transaction string
	BaseDigest  [32]byte
	Zone        protocol.ZoneKey
	Source      string
	Mutations   []Mutation
	After       uint64
	Through     uint64
}
type DataResponse struct {
	Progress  map[string]uint64
	Receipts  []Receipt
	Applied   bool
	Mutation  *Mutation
	Topology  Topology
	Inventory []DataSnapshot
	Mutations []Mutation
	Fence     *Fence
}
type DataRPC interface {
	Call(context.Context, string, DataRequest) (DataResponse, error)
}
type Coordinator struct {
	Authority AuthorityClient
	Peers     DataRPC
}

func (c *Coordinator) call(ctx context.Context, state *State, node string, req DataRequest) (DataResponse, error) {
	member, ok := state.Members[node]
	if !ok {
		return DataResponse{}, fmt.Errorf("unknown participant %s", node)
	}
	req.Cluster = state.Cluster
	return c.Peers.Call(ctx, member.Endpoint, req)
}

// Change is restartable with the same operation ID. A transient failure leaves
// the durable intent pending. A caller must explicitly commit Abort to thaw it.
func (c *Coordinator) Change(ctx context.Context, request Command) (*State, error) {
	request.Kind = "begin"
	state, err := c.Authority.Execute(ctx, request)
	if err != nil {
		return nil, err
	}
	return c.Resume(ctx, state, request.ID)
}
func (c *Coordinator) Resume(ctx context.Context, state *State, id string) (*State, error) {
	tx := state.Transactions[id]
	if tx == nil {
		return nil, ErrConflict
	}
	if tx.Status == "aborted" {
		return state, errors.Join(ErrAborted, c.reconcile(ctx, state, id))
	}
	if tx.Status == "committed" {
		return state, c.reconcile(ctx, state, id)
	}
	base, err := tx.Base.View()
	if err != nil {
		return nil, err
	}
	next, err := protocol.Apply(base, tx.Plan.Delta())
	if err != nil {
		return nil, err
	}
	// Capture and drain while the owners are still writable. A receiver reports
	// its persisted sequence after a dropped ACK, so retry cannot reset staging.
	for _, owner := range base.Active {
		inventory, err := c.call(ctx, state, owner.Name, DataRequest{Operation: "inventory", Transaction: id})
		if err != nil {
			return nil, err
		}
		if err := c.prepareSource(ctx, state, id, owner.Name, next, inventory.Inventory); err != nil {
			return nil, err
		}
	}
	// Durable fences precede every metadata fence acknowledgement. An unseen
	// zone created during copy appears in the final source inventory here.
	for _, owner := range base.Active {
		response, err := c.call(ctx, state, owner.Name, DataRequest{Operation: "freeze", Transaction: id, BaseDigest: base.Digest})
		if err != nil {
			return nil, err
		}
		state, err = c.Authority.Execute(ctx, Command{Cluster: state.Cluster, Kind: "fence", ID: id, Fence: response.Fence})
		if err != nil {
			return nil, err
		}
	}
	tx = state.Transactions[id]
	for _, owner := range base.Active {
		inventory, err := c.call(ctx, state, owner.Name, DataRequest{Operation: "inventory", Transaction: id})
		if err != nil {
			return nil, err
		}
		groups := movingSnapshots(inventory.Inventory, owner.Name, next)
		seals := map[string][]ZoneSeal{}
		for _, seal := range tx.Fences[owner.Name].Zones {
			target := next.NameOf(next.Owner(seal.Zone.ID))
			if target != owner.Name {
				seals[target] = append(seals[target], seal)
			}
		}
		for target, batch := range groups {
			prepared, err := c.call(ctx, state, target, DataRequest{Operation: "prepare", Transaction: id, Source: owner.Name, Snapshots: batch})
			if err != nil {
				return nil, err
			}
			for _, seal := range seals[target] {
				after, ok := prepared.Progress[sealKey(seal.Zone)]
				if !ok {
					return nil, ErrNotReady
				}
				if err := c.catchup(ctx, state, id, owner.Name, target, seal.Zone, after, seal.Seq); err != nil {
					return nil, err
				}
			}
			proof, err := c.call(ctx, state, target, DataRequest{Operation: "certify-batch", Transaction: id, Source: owner.Name, Seals: seals[target]})
			if err != nil {
				return nil, err
			}
			state, err = c.Authority.Execute(ctx, Command{Cluster: state.Cluster, Kind: "receipts", ID: id, Receipts: proof.Receipts})
			if err != nil {
				return nil, err
			}
		}
	}
	state, err = c.Authority.Execute(ctx, Command{Cluster: state.Cluster, Kind: "commit", ID: id})
	if err != nil {
		return nil, err
	}
	return state, c.reconcile(ctx, state, id)
}
func movingSnapshots(snapshots []DataSnapshot, source string, next *protocol.View) map[string][]DataSnapshot {
	groups := map[string][]DataSnapshot{}
	for _, snap := range snapshots {
		target := next.NameOf(next.Owner(snap.Zone.ID))
		if target != source {
			groups[target] = append(groups[target], snap)
		}
	}
	return groups
}
func (c *Coordinator) prepareSource(ctx context.Context, state *State, id, source string, next *protocol.View, snapshots []DataSnapshot) error {
	progress := map[string]uint64{}
	for target, batch := range movingSnapshots(snapshots, source, next) {
		prepared, err := c.call(ctx, state, target, DataRequest{Operation: "prepare", Transaction: id, Source: source, Snapshots: batch})
		if err != nil {
			return err
		}
		for _, snap := range batch {
			seq, ok := prepared.Progress[sealKey(snap.Zone)]
			if !ok {
				return ErrNotReady
			}
			progress[sealKey(snap.Zone)] = seq
		}
	}
	previous := map[string]uint64{}
	for attempt := 0; attempt < 4; attempt++ {
		current, err := c.call(ctx, state, source, DataRequest{Operation: "inventory", Transaction: id})
		if err != nil {
			return err
		}
		converged := true
		for _, snap := range current.Inventory {
			key := sealKey(snap.Zone)
			after, tracked := progress[key]
			if !tracked {
				continue
			} // newly created zones are captured by freeze
			if after > snap.Seq {
				return ErrSequence
			}
			pending := snap.Seq - after
			if pending == 0 {
				continue
			}
			converged = false
			if old, ok := previous[key]; ok && attempt > 1 && pending >= old {
				return protocol.ErrRhoDiverged
			}
			target := next.NameOf(next.Owner(snap.Zone.ID))
			if err := c.catchup(ctx, state, id, source, target, snap.Zone, after, snap.Seq); err != nil {
				return err
			}
			progress[key], previous[key] = snap.Seq, pending
		}
		if converged {
			return nil
		}
	}
	return protocol.ErrRhoDiverged
}
func (c *Coordinator) catchup(ctx context.Context, state *State, id, source, target string, z protocol.ZoneKey, after, through uint64) error {
	if after == through {
		return nil
	}
	response, err := c.call(ctx, state, source, DataRequest{Operation: "mutations", Transaction: id, Zone: z, After: after, Through: through})
	if err != nil {
		return err
	}
	_, err = c.call(ctx, state, target, DataRequest{Operation: "mirror", Transaction: id, Zone: z, Mutations: response.Mutations})
	return err
}
func (c *Coordinator) reconcile(ctx context.Context, state *State, id string) error {
	var failures []error
	participants := map[string]Member{}
	for _, vnode := range state.Topology.Active {
		if member, ok := state.Members[vnode.Name]; ok {
			participants[vnode.Name] = member
		}
	}
	if tx := state.Transactions[id]; tx != nil {
		for _, vnode := range tx.Base.Active {
			if member, ok := state.Members[vnode.Name]; ok {
				participants[vnode.Name] = member
			}
		}
		for _, vnode := range tx.Plan.Add {
			if member, ok := state.Members[vnode.Name]; ok {
				participants[vnode.Name] = member
			}
		}
	}
	for _, member := range participants {
		if _, err := c.call(ctx, state, member.VNode.Name, DataRequest{Operation: "reconcile"}); err != nil {
			failures = append(failures, fmt.Errorf("reconcile %s: %w", member.VNode.Name, err))
		}
	}
	return errors.Join(failures...)
}
func (c *Coordinator) Abort(ctx context.Context, cluster, id string) (*State, error) {
	state, err := c.Authority.Execute(ctx, Command{Cluster: cluster, Kind: "abort", ID: id})
	if err != nil {
		return nil, err
	}
	return state, c.reconcile(ctx, state, id)
}
