package storage

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// A unit is a region transferred whole (UNIT-1): an address prefix carved
// from a right of its source. Its zones have no state of their own.
//
//	BeginCausalUnit  source    carve the region and pin it for the target
//	(admission)      both      the ticket, as for any transfer
//	(copy)           source    Snapshots of UnitZones, while the unit is written
//	ForceFreezeRegion source   the unit refuses writes
//	SealUnit         source    digest, barrier and emission in one commit
//	InstallUnit      target    rows and right in one commit
//	CompleteCausal   source    the durable acknowledgement
//
// The source keeps the frozen rows until the target answers its install, so
// the target needs no durable copy before it: a target that lost what it
// received is sent the unit again.

// BeginCausalUnit carves region out of the right input and pins it for
// target, in one commit. The rest of the right stays this disk's, writable.
func (s *Store) BeginCausalUnit(input causal.Digest, target causal.Endpoint, region tree.Region) (CausalTransfer, error) {
	return s.reserveTransfer(input, target, region, true, true)
}

// unitAllowed refuses a unit the cold state forbids: a pinned disk moves
// nothing, a draining disk only towards the survivor of its drain.
func unitAllowed(tx *Tx, target causal.Endpoint) error {
	status, err := coldStatus(tx)
	if err != nil {
		return err
	}
	if status.Pin != nil || status.Drain != nil && status.Drain.Target != target {
		return ErrNotReady
	}
	return nil
}

// regionZones lists up to limit zones of region that hold rows, after the
// given one, whoever may write them: a frozen or ceded zone is listed too.
func (s *Store) regionZones(ctx context.Context, region tree.Region, after *tree.ZoneKey, limit int) (keys []tree.ZoneKey, err error) {
	err = s.spatialView(ctx, func(_ *Tx, root *spatialNode) error {
		var visited uint64
		keys, visited = spatialPage(root, region, after, limit)
		s.spatial.visits.Add(visited)
		return ctx.Err()
	})
	return keys, err
}

// UnitZones lists every zone of region that holds rows, in address order.
func (s *Store) UnitZones(ctx context.Context, region tree.Region) ([]tree.ZoneKey, error) {
	const page = 4096
	var zones []tree.ZoneKey
	for {
		var after *tree.ZoneKey
		if len(zones) > 0 {
			after = &zones[len(zones)-1]
		}
		keys, err := s.regionZones(ctx, region, after, page)
		if err != nil {
			return nil, err
		}
		zones = append(zones, keys...)
		if len(keys) < page {
			return zones, nil
		}
	}
}

// unitDigest is the digest and the barrier of a unit made of these zones.
func unitDigest(seals []ZoneSeal) (causal.Digest, uint64) {
	var barrier uint64
	zones := make([]zoneSeal, len(seals))
	for i, seal := range seals {
		zones[i] = zoneSeal{Zone: seal.Zone, Digest: causal.Digest(seal.Digest)}
		barrier = max(barrier, seal.Seq)
	}
	return regionDigest(zones), barrier
}

// SealUnit closes a frozen unit. When copied is exactly its content, zone by
// zone and sequence by sequence, the cession takes the digest and leaves this
// disk in one commit. Otherwise nothing changes and SealUnit returns the
// zones to copy again: written or born after their copy.
func (s *Store) SealUnit(ctx context.Context, id causal.TransferID, copied map[tree.ZoneKey]ZoneSeal) (c causal.Cession, stale []tree.ZoneKey, err error) {
	t, err := read(s, func(tx *Tx) (CausalTransfer, error) {
		state, e := readCausal(tx)
		if e != nil {
			return CausalTransfer{}, e
		}
		return s.outgoingTransfer(state, id)
	})
	if err != nil || t.Phase >= causal.TransferIssued {
		return t.Cession, nil, err
	}
	if !t.Unit || t.Phase != causal.TransferSealed {
		return t.Cession, nil, ErrNotReady
	}
	// The unit is frozen: what is read from here on no longer changes.
	zones, err := s.UnitZones(ctx, t.Cession.Region)
	if err != nil {
		return t.Cession, nil, err
	}
	seqs, err := s.ZoneSeqs(zones)
	if err != nil {
		return t.Cession, nil, err
	}
	seals := make([]ZoneSeal, len(zones))
	for i, z := range zones {
		seal, ok := copied[z]
		if !ok || seal.Seq != seqs[i] {
			stale = append(stale, z)
		}
		seals[i] = seal
	}
	if len(stale) > 0 {
		return t.Cession, stale, nil
	}
	digest, barrier := unitDigest(seals)
	err = s.updateCausal(func(tx *Tx, state CausalState) error {
		current, e := s.outgoingTransfer(state, id)
		if e != nil {
			return e
		}
		if current.Phase < causal.TransferSealed {
			return ErrNotReady
		}
		if current.Phase == causal.TransferSealed {
			current.Cession.DataDigest, current.Cession.Barrier = digest, barrier
			self := causal.Owner{VNode: s.node, Storage: storageID(tx)}
			if state.Permissions, current.PermissionTransfer, e = state.Permissions.Emit(current.PermissionTransfer, self); e != nil {
				return e
			}
			state.Transfers[id] = current
			if e = replaceReadDelegation(tx, current.Cession.Region, &current.Cession.Target, id.Sequence); e != nil {
				return e
			}
			e = writeCausal(tx, state)
		}
		c = current.Cession
		return e
	})
	return c, nil, err
}

// UnitZone is a zone of a unit as its target holds it before the install:
// sealed and decoded when it arrived, so the install only writes.
type UnitZone struct {
	seal ZoneSeal
	copy certifiedCopy
}

// PrepareUnitZone seals and decodes a received snapshot.
func PrepareUnitZone(snap Snapshot) (UnitZone, error) {
	seal, err := snap.Seal()
	if err != nil {
		return UnitZone{}, err
	}
	zone := UnitZone{seal: seal, copy: certifiedCopy{seal: seal, records: snap.Records}}
	for _, op := range snap.Requests {
		raw, err := json.Marshal(op)
		if err != nil {
			return UnitZone{}, err
		}
		zone.copy.receipts = append(zone.copy.receipts, stagedReceipt{key: []byte(op.RequestID), value: raw})
	}
	return zone, nil
}

func (z UnitZone) Zone() tree.ZoneKey { return z.seal.Zone }

// InstallUnit installs a unit this disk admitted. The zones must be the
// content the cession's digest names, no zone more and none less; otherwise
// ErrSequence asks the source to send the unit again. The rows are written
// and the right installed in one commit, and the rights that became siblings
// are merged in it. A unit already installed is acknowledged again.
func (s *Store) InstallUnit(c causal.Cession, zones []UnitZone) error {
	if c.Cluster != s.cluster {
		return ErrWrongCluster
	}
	seals := make([]ZoneSeal, len(zones))
	for i, zone := range zones {
		if !covers(c, zone.seal.Zone.ID) {
			return ErrConflict
		}
		seals[i] = zone.seal
	}
	digest, barrier := unitDigest(seals)
	matches := digest == c.DataDigest && barrier == c.Barrier
	return s.updateCausal(func(tx *Tx, state CausalState) error {
		self := causal.Owner{VNode: s.node, Storage: storageID(tx)}
		t, known := state.Transfers[c.ID]
		var current *causal.PermissionTransfer
		if known {
			current = &t.PermissionTransfer
		}
		status, e := state.Permissions.Inspect(c, current, self)
		if e != nil || status == causal.TicketClosed {
			return e
		}
		if !matches {
			return ErrSequence
		}
		if t.PermissionTransfer, e = causal.Seal(t.PermissionTransfer, c); e != nil {
			return e
		}
		if state.Permissions, t.PermissionTransfer, _, e = state.Permissions.Install(c, &t.PermissionTransfer, self); e != nil {
			return e
		}
		state.Transfers[c.ID] = t
		for i := range zones {
			zones[i].copy.source = c.Source.VNode
			if e = s.installCopy(tx, "", zones[i].seal, &zones[i].copy); e != nil {
				return e
			}
		}
		if e = replaceReadDelegation(tx, c.Region, nil, 0); e != nil {
			return e
		}
		if e = tx.del(stagingRows(c.ID.String())); e != nil {
			return e
		}
		plan := newCoalescePlan(state, self)
		for cursor := 0; cursor < len(plan.queue); cursor++ {
			if e = plan.mergeSibling(plan.queue[cursor], s.cluster, self); e != nil {
				return e
			}
		}
		state.Permissions = plan.permissions
		return s.writeCausalChecked(tx, state)
	})
}

// dropCededUnit deletes the rows of the zones an installed unit ceded, 256
// zones a commit. A unit has no snapshot row to name them: its region does.
func (s *Store) dropCededUnit(id causal.TransferID) error {
	t, source, err := s.cededUnit(id)
	if err != nil || !source {
		return err
	}
	ctx := context.Background()
	var after *tree.ZoneKey
	for {
		zones, err := s.regionZones(ctx, t.Cession.Region, after, 256)
		if err != nil || len(zones) == 0 {
			return err
		}
		after = &zones[len(zones)-1]
		err = s.updateCausalKind(commitCollect, func(tx *Tx, state CausalState) error {
			if current, ok := state.Transfers[id]; !ok || current.Phase != causal.TransferInstalled {
				return ErrNotReady
			}
			cached, e := s.causalSnapshot(tx)
			if e != nil {
				return e
			}
			for _, z := range zones {
				// A zone this disk may write again was taken back since.
				if e = s.writableIn(tx, cached, z); !errors.Is(e, ErrNotOwner) {
					continue
				}
				if e = s.dropLiveZone(tx, zoneBytes(z)); e != nil {
					return e
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
}

// cededUnit is the installed unit id, and whether this disk was its source.
func (s *Store) cededUnit(id causal.TransferID) (t CausalTransfer, source bool, err error) {
	err = s.view(func(tx *Tx) error {
		state, e := readCausal(tx)
		if e != nil {
			return e
		}
		t = state.Transfers[id]
		source = t.Unit && t.Phase == causal.TransferInstalled && t.Cession.Source.Storage == storageID(tx)
		return nil
	})
	return t, source, err
}

// DeepestRight is, among the native rights inside region that no unfinished
// transfer of this disk pins, the one whose region fixes the most bits.
//
// Carving a unit leaves one remainder per bit the unit fixed, each deeper
// than the one before. Taking the deepest first sends the pieces of a right
// in the order of a depth-first walk, so the target only ever holds, at one
// depth, a piece and its sibling: merging siblings as they arrive gives the
// right back. Any other order lets two pieces merge that are not siblings,
// and their own siblings then stay apart for good.
func (s *Store) DeepestRight(region tree.Region) (causal.Right, bool, error) {
	var best causal.Right
	depth := -1
	err := s.view(func(tx *Tx) error {
		state, e := readCausal(tx)
		if e != nil {
			return e
		}
		pinned := map[causal.Digest]bool{}
		for _, t := range state.Transfers {
			if t.Cession.Source.Storage == storageID(tx) && t.Phase < causal.TransferInstalled {
				pinned[t.Cession.Input.ID] = true
			}
		}
		for _, r := range state.Permissions.Native {
			if part, ok := r.Region.Intersect(region); pinned[r.ID] || !ok || part != r.Region {
				continue
			}
			if fixed := r.Region.Fixed(); fixed > depth {
				best, depth = r, fixed
			}
		}
		return nil
	})
	return best, depth >= 0, err
}
