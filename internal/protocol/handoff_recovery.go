package protocol

import (
	"fmt"
)

// Role is reconstructed from the persisted topology, never from "I used
// to be the donor" in process memory.
type Role uint8

const (
	RoleActiveOwner Role = iota
	RoleStaging
	RoleResidual
	RoleForwardOnly
)

func (r Role) String() string {
	switch r {
	case RoleActiveOwner:
		return "ACTIVE_OWNER"
	case RoleStaging:
		return "STAGING"
	case RoleResidual:
		return "RESIDUAL"
	default:
		return "FORWARD_ONLY"
	}
}

// RoleFromView is the restart law: view := Current(); if
// view.Owner(z)==me then recover as owner, else staging/residual/forward-only.
func RoleFromView(view *View, zone, me ID) Role {
	if view == nil || me.IsZero() {
		return RoleForwardOnly
	}
	if view.Owner(zone) == me {
		return RoleActiveOwner
	}
	return RoleForwardOnly
}

// IntentStatus is the durable topology-intent lifecycle.
type IntentStatus uint8

const (
	IntentNone IntentStatus = iota
	IntentPending
	IntentCommitted
	IntentSuperseded
)

func (s IntentStatus) String() string {
	switch s {
	case IntentPending:
		return "PENDING"
	case IntentCommitted:
		return "COMMITTED"
	case IntentSuperseded:
		return "SUPERSEDED"
	default:
		return "NONE"
	}
}

// Durable is what survives a crash. Volatile donor/receiver structs do not.
type Durable struct {
	View     *View
	Intent   *Intent
	Status   IntentStatus
	FreezeF  uint64
	OpIDs    map[string]struct{}
	Reserved int64
	Staging  int64
	Residual int64
	Acked    map[string]struct{}
}

// ResolveIntent applies a pending intent against the persisted view.
// If CAS already landed, the intent is committed/idempotent.
func ResolveIntent(store *TopologyStore, intent Intent) (IntentStatus, error) {
	if store == nil {
		return IntentNone, fmt.Errorf("nil topology store")
	}
	cur := store.Current()
	already := true
	for _, d := range intent.Delta.Add {
		if !cur.HasID(d.ID) && !cur.HasName(d.Name) {
			already = false
			break
		}
	}
	if already && len(intent.Delta.Add) > 0 {
		return IntentCommitted, nil
	}
	if len(intent.Delta.Add) == 0 && len(intent.Delta.Remove) == 0 {
		return IntentSuperseded, nil
	}
	_, err := store.CAS(intent.BaseDigest, intent.Delta)
	if err == nil {
		return IntentCommitted, nil
	}
	if err == ErrStaleTopology {
		return IntentSuperseded, nil
	}
	return IntentPending, err
}

// RecoverWorld rebuilds roles from Durable.View. Local "I was donor" is ignored.
func RecoverWorld(d Durable, me ID, zones []ID) map[ID]Role {
	out := make(map[ID]Role, len(zones))
	for _, z := range zones {
		out[z] = RoleFromView(d.View, z, me)
	}
	return out
}
