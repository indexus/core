package causal

import (
	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/tree"
	"testing"
)

func TestRetirementUsesCausalClockAndCannotResurrect(t *testing.T) {
	root, g, joined, _ := fixture(t)
	original := joined.Activations[0]
	parent := joined.Certificates[0]
	back := Certificate{Cluster: g.Cluster, Operation: "compact-j", Previous: Token{parent.Digest(), 0}, From: original.Holder, Outputs: []Grant{{parent.Outputs[0].Region, g.Holder}}}
	retired := RetirementRecord{VNode: original.VNode, From: original.Holder, Op: Dot{original.Holder.Storage, 2}, Dependencies: Frontier{original.Holder.Storage: 1}, Proof: []Token{{back.Digest(), 0}}}
	r := replica(t, root, g)
	merge(t, r, joined)
	merge(t, r, TopologyDelta{Certificates: []Certificate{back}, Retirements: []RetirementRecord{retired}})
	if r.Current().HasName(original.VNode.Name) || !r.IsRetired(original.VNode.Name) || r.Frontier()[original.Holder.Storage] != 2 {
		t.Fatal("retirement did not advance causal clock")
	}
	merge(t, r, joined)
	if r.Current().Len() != 1 {
		t.Fatal("ancient activation resurrected retired vnode")
	}
	copy := replica(t, root, g)
	merge(t, copy, r.DeltaSince(nil))
	if copy.Current().Digest != r.Current().Digest {
		t.Fatal("full history cannot reconstruct retired topology")
	}
	// A new activation depends on the retirement, not on the obsolete grow-only view.
	child := vnode("fresh", 64)
	view := r.Current()
	_ = view.Add(child.Name, child.ID)
	cell, _ := tree.Cell(view, child.Name)
	authority, _ := NewAuthority(g)
	_ = authority.Merge(r.DeltaSince(nil).Certificates)
	leaves, _ := authority.Leaves(cell)
	var delta TopologyDelta
	target := Holder{"fresh", "fresh", "fresh-disk"}
	for i, token := range leaves {
		grant, _ := authority.Grant(token)
		part, _ := grant.Region.Intersect(cell)
		outputs := []Grant{{part, target}}
		for _, remainder := range grant.Region.Subtract(part) {
			outputs = append(outputs, Grant{remainder, grant.Holder})
		}
		c := Certificate{Cluster: g.Cluster, Operation: string(rune('a' + i)), Previous: token, From: grant.Holder, Outputs: outputs}
		delta.Certificates = append(delta.Certificates, c)
		delta.Activations = append(delta.Activations, ActivationRecord{VNode: child, Holder: target, Op: Dot{target.Storage, 1}, Dependencies: r.Frontier(), Proof: []Token{{c.Digest(), 0}}})
		break // ACT-1 needs one installed region.
	}
	merge(t, r, delta)
	if !r.Current().HasName("fresh") {
		t.Fatal("growth after retirement failed")
	}
	intentView := copy.Current()
	plan := protocol.TopologyPlan{BaseDigest: intentView.Digest, Reason: protocol.ReasonRegionalAdd, Add: []tree.VNodeDescriptor{child}}
	if err := copy.Merge(TopologyDelta{Intents: []JoinIntent{{Author: target, Dependencies: copy.Frontier(), Plan: plan}}}); err != nil {
		t.Fatalf("new intent after compaction: %v", err)
	}
	resurrect := original
	resurrect.Op.Sequence = 3
	resurrect.Dependencies = copy.Frontier()
	if err := copy.Merge(TopologyDelta{Activations: []ActivationRecord{resurrect}}); err == nil {
		t.Fatal("new activation reused a retired identity")
	}
	// The mesh publishes activations without a frontier: same refusals.
	lean := resurrect
	lean.Dependencies = nil
	if err := copy.Merge(TopologyDelta{Activations: []ActivationRecord{lean}}); err == nil {
		t.Fatal("lean activation reused a retired identity")
	}
	renamed := lean
	renamed.VNode.Name, renamed.Holder.VNode = "other", "other"
	if err := copy.Merge(TopologyDelta{Activations: []ActivationRecord{renamed}}); err == nil {
		t.Fatal("lean activation took a retired ID under another name")
	}
	if copy.Current().HasName(original.VNode.Name) || copy.Current().HasName("other") {
		t.Fatal("retired vnode back in the view")
	}
}
