package summary

import (
	"context"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/tree"
)

func TestRemoteDataCertificateDoesNotRefoldUnchangedLocalData(t *testing.T) {
	peers := peerTransport{}
	observer := describedService(t, "observer", peers)
	donor := describedService(t, "donor", peers)
	donor.VNode.ID = tree.ID{81, 1}
	target := describedService(t, "target", peers)
	target.VNode.ID = tree.ID{161, 1}
	for _, s := range []*mesh.Service{observer, donor, target} {
		peers[s.Self.Host] = s
		t.Cleanup(s.Close)
	}
	initCluster(t, observer, donor, target)
	ctx := context.Background()
	if err := donor.Join(ctx); err != nil {
		t.Fatal(err)
	}
	if err := target.Join(ctx); err != nil {
		t.Fatal(err)
	}
	mark := New(observer, 1, Hooks{Quiet: func() bool { return false }})
	before, err := observer.Store.CausalRouting()
	if err != nil {
		t.Fatal(err)
	}
	mark.SetView(before.Current(), true, false)
	if _, err := mark.Fold(ctx, true); err != nil {
		t.Fatal(err)
	}
	revision := observer.Store.LocalTransferRevision()
	// A valid, empty data certificate between two other disks changes neither
	// this observer's membership/placement nor its local installation state.
	state, err := donor.Store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	authority, err := state.Authority()
	if err != nil {
		t.Fatal(err)
	}
	var token causal.Token
	var region tree.Region
	for _, candidate := range state.Installed {
		grant, e := authority.Grant(candidate)
		if e != nil {
			t.Fatal(e)
		}
		_, used := authority.Successor(candidate)
		if !used && grant.Holder == donor.Self {
			token, region = candidate, grant.Region
			break
		}
	}
	if token == (causal.Token{}) {
		t.Fatal("missing donor token")
	}
	if _, err := donor.Store.PrepareCausal("remote-only", token, target.Self, region); err != nil {
		t.Fatal(err)
	}
	if _, err := donor.Store.EmitCausal("remote-only"); err != nil {
		t.Fatal(err)
	}
	_, _, delta, err := donor.Store.CausalKnowledge(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := observer.Store.MergeCausal(delta); err != nil {
		t.Fatal(err)
	}
	after, err := observer.Store.CausalRouting()
	if err != nil {
		t.Fatal(err)
	}
	if before.FactsDigest() == after.FactsDigest() || before.RoutingDigest() != after.RoutingDigest() || observer.Store.LocalTransferRevision() != revision {
		t.Fatal("unrelated graph change affected local routing/transfer projection")
	}
	if ran, err := mark.Fold(ctx, false); err != nil || ran {
		t.Fatalf("unrelated remote fact rescanned local data: ran=%v err=%v", ran, err)
	}
	// A local transfer step must invalidate that same repair projection.
	own, err := observer.Store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	graph, _ := own.Authority()
	for _, candidate := range own.Installed {
		grant, e := graph.Grant(candidate)
		if e != nil {
			t.Fatal(e)
		}
		_, used := graph.Successor(candidate)
		if !used && grant.Holder == observer.Self {
			if _, err := observer.Store.BeginCausal(ctx, "local-change", candidate, target.Self, grant.Region); err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	if ran, err := mark.Fold(ctx, false); err != nil || !ran {
		t.Fatalf("local step did not invalidate fold: ran=%v err=%v", ran, err)
	}
}
