package storage

import (
	"errors"
	"testing"

	"github.com/indexus/go-indexus-core/internal/protocol"
)

func proposal(t *testing.T) (State, Command, ZoneSeal) {
	t.Helper()
	z, err := protocol.NewZoneKey("demo", "aa")
	if err != nil {
		t.Fatal(err)
	}
	donor := z.ID
	donor[0] ^= 0x80
	s := State{}
	initial := Member{VNode: protocol.VNodeDescriptor{Name: "donor", ID: donor}, Endpoint: "http://donor"}
	if err := s.apply(Command{Cluster: "test", Kind: "init", Initial: &initial}); err != nil {
		t.Fatal(err)
	}
	target := Member{VNode: protocol.VNodeDescriptor{Name: "target", ID: z.ID}, Endpoint: "http://target"}
	c := Command{Cluster: "test", Kind: "begin", ID: "move-1", Plan: protocol.TopologyPlan{BaseDigest: s.Topology.Digest, Add: []protocol.VNodeDescriptor{target.VNode}}, Members: []Member{target}}
	seal := ZoneSeal{Zone: z, Seq: 7, Digest: digest("snapshot-through-7"), Items: 1, Bytes: 20}
	return s, c, seal
}
func TestCommitRequiresMatchingDurableEvidence(t *testing.T) {
	s, begin, seal := proposal(t)
	if err := s.apply(begin); err != nil {
		t.Fatal(err)
	}
	commit := Command{Cluster: "test", Kind: "commit", ID: begin.ID}
	if err := s.apply(commit); !errors.Is(err, ErrNotReady) {
		t.Fatalf("commit without fence: %v", err)
	}
	fence := Command{Cluster: "test", Kind: "fence", ID: begin.ID, Fence: &Fence{Node: "donor", BaseDigest: begin.Plan.BaseDigest, Zones: []ZoneSeal{seal}}}
	if err := s.apply(fence); err != nil {
		t.Fatal(err)
	}
	if err := s.apply(commit); !errors.Is(err, ErrNotReady) {
		t.Fatalf("commit without receiver: %v", err)
	}
	receipt := Command{Cluster: "test", Kind: "receipt", ID: begin.ID, Receipt: &Receipt{Source: "donor", Target: "target", Seal: seal}}
	receipt.Receipt.Seal.Seq++
	if err := s.apply(receipt); !errors.Is(err, ErrConflict) {
		t.Fatalf("wrong watermark accepted: %v", err)
	}
	receipt.Receipt.Seal = seal
	if err := s.apply(receipt); err != nil {
		t.Fatal(err)
	}
	if err := s.apply(commit); err != nil {
		t.Fatal(err)
	}
	gen := s.Topology.Generation
	if err := s.apply(commit); err != nil {
		t.Fatal(err)
	}
	if s.Topology.Generation != gen || gen != 2 {
		t.Fatal("duplicate commit advanced generation")
	}
	v, err := s.Topology.View()
	if err != nil {
		t.Fatal(err)
	}
	if v.NameOf(v.Owner(seal.Zone.ID)) != "target" {
		t.Fatal("wrong owner after commit")
	}
	if err := s.apply(Command{Cluster: "test", Kind: "abort", ID: begin.ID}); !errors.Is(err, ErrConflict) {
		t.Fatal("committed intent aborted")
	}
}
func TestProposalReplayCannotChangeDecision(t *testing.T) {
	s, begin, _ := proposal(t)
	if err := s.apply(begin); err != nil {
		t.Fatal(err)
	}
	if err := s.apply(begin); err != nil {
		t.Fatal(err)
	}
	changed := begin
	changed.Plan.Reason = protocol.ReasonHotSplit
	if err := s.apply(changed); !errors.Is(err, ErrConflict) {
		t.Fatal("identity reused for another plan")
	}
	other := begin
	other.ID = "other"
	if err := s.apply(other); !errors.Is(err, ErrConflict) {
		t.Fatal("two transactions concurrently admitted")
	}
	if err := s.apply(Command{Cluster: "test", Kind: "abort", ID: begin.ID}); err != nil {
		t.Fatal(err)
	}
	if err := s.apply(Command{Cluster: "test", Kind: "commit", ID: begin.ID}); !errors.Is(err, ErrConflict) {
		t.Fatal("aborted transaction committed")
	}
	if s.Topology.Generation != 1 {
		t.Fatal("abort changed owner generation")
	}
}

func TestSpawnProposalRequiresEveryExactMember(t *testing.T) {
	s, begin, _ := proposal(t)
	second := begin.Members[0]
	second.VNode.Name = "second"
	second.VNode.ID[0] ^= 0x40
	second.Endpoint = "http://second"
	begin.Plan.Add = append(begin.Plan.Add, second.VNode)
	reserve := Command{Cluster: "test", Kind: "propose", ID: begin.ID, Plan: begin.Plan}
	if err := s.apply(reserve); err != nil {
		t.Fatal(err)
	}
	if err := s.apply(reserve); err != nil {
		t.Fatal(err)
	}
	if err := s.apply(begin); !errors.Is(err, ErrConflict) {
		t.Fatalf("partial begin: %v", err)
	}
	register := Command{Cluster: "test", Kind: "register", ID: begin.ID, Members: begin.Members}
	if err := s.apply(register); err != nil {
		t.Fatal(err)
	}
	if s.Pending != "" || s.Topology.Generation != 1 {
		t.Fatal("partial spawn activated")
	}
	wrong := second
	wrong.VNode.ID[1] ^= 1
	register.Members = []Member{wrong}
	if err := s.apply(register); !errors.Is(err, ErrConflict) {
		t.Fatalf("unplanned vnode accepted: %v", err)
	}
	register.Members = []Member{second}
	if err := s.apply(register); err != nil {
		t.Fatal(err)
	}
	if s.Proposal != nil || s.Pending != begin.ID {
		t.Fatal("complete spawn did not prepare exact plan")
	}
	if digest(s.Transactions[begin.ID].Plan) != digest(begin.Plan) {
		t.Fatal("plan changed between spawn and activation")
	}
	if s.Topology.Generation != 1 {
		t.Fatal("registration bypassed handoff")
	}
}

func TestQuorumReadCloneCannotMutateAuthority(t *testing.T) {
	s, begin, seal := proposal(t)
	if err := s.apply(begin); err != nil {
		t.Fatal(err)
	}
	f := Fence{Node: "donor", BaseDigest: begin.Plan.BaseDigest, Zones: []ZoneSeal{seal}}
	if err := s.apply(Command{Cluster: "test", Kind: "fence", ID: begin.ID, Fence: &f}); err != nil {
		t.Fatal(err)
	}
	s.StorageIDs = map[string]string{"donor": "volume-1"}
	before := digest(s)
	copy := s.clone()
	copy.Topology.Active[0].Name = "corrupted"
	copy.StorageIDs["donor"] = "empty-disk"
	copy.Members["donor"] = Member{}
	tx := copy.Transactions[begin.ID]
	tx.Base.Active[0].Name = "corrupted"
	tx.Plan.Add[0].Name = "corrupted"
	f = tx.Fences["donor"]
	f.Zones[0].Seq++
	tx.Fences["donor"] = f
	tx.Receipts["injected"] = Receipt{}
	if digest(s) != before {
		t.Fatal("caller mutated quorum-owned state")
	}
}
