package causal

import "github.com/indexus/go-indexus-core/internal/protocol"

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
