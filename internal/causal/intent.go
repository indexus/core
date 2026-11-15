package causal

import (
	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// JoinIntent reserves exact proposed vnode identities but grants neither routing
// membership nor write authority. Independent intents can coexist.
type JoinIntent struct {
	Author       Holder
	Dependencies Frontier
	Plan         protocol.TopologyPlan
}

func (i JoinIntent) Digest() Digest { return Hash(i) }
func (t *TopologyReplica) validateIntent(intent JoinIntent) error {
	if !intent.Author.Valid() || len(intent.Plan.Add) == 0 || len(intent.Plan.Remove) != 0 {
		return ErrConflict
	}
	view, err := t.dependencyView(intent.Dependencies)
	if err != nil {
		return err
	}
	_, err = protocol.ValidatePlan(view, intent.Plan, nil)
	return err
}

// fulfilled reports that every vnode an intent reserved has been activated,
// and perhaps retired since. Such an intent carries no more information: only
// its author reads intents, to know what is left to spawn. Activations and
// retirements are never undone, so a fulfilled intent stays fulfilled, and
// dropping it is the same decision on every replica. Without this, intents
// and their frontiers would grow with the square of the cluster.
func fulfilled(view *tree.View, intent JoinIntent) bool {
	for _, vnode := range intent.Plan.Add {
		if !view.HasID(vnode.ID) && !view.IsRetiredID(vnode.ID) {
			return false
		}
	}
	return len(intent.Plan.Add) > 0
}
