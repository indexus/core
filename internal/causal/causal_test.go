package causal

import (
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"testing"

	"github.com/indexus/go-indexus-core/internal/protocol"
)

func vnode(name string, first byte) protocol.VNodeDescriptor {
	return protocol.VNodeDescriptor{Name: name, ID: protocol.ID{first, 1}}
}
func TestCellMatchesIndependentXORDistance(t *testing.T) {
	rng := rand.New(rand.NewSource(19))
	for trial := 0; trial < 40; trial++ {
		view := protocol.NewView(0)
		for _, value := range rng.Perm(256)[:1+trial] {
			n := vnode(fmt.Sprint(value), byte(value))
			if err := view.Add(n.Name, n.ID); err != nil {
				t.Fatal(err)
			}
		}
		for _, n := range view.Active {
			region, err := Cell(view, n.Name)
			if err != nil {
				t.Fatal(err)
			}
			for key := 0; key < 256; key++ {
				id := protocol.ID{byte(key), 17}
				// Independent exhaustive reference, not Region or View.Owner.
				winner := view.Active[0]
				for _, other := range view.Active {
					if byte(key)^other.ID[0] < byte(key)^winner.ID[0] {
						winner = other
					}
				}
				if region.Contains(id) != (winner == n) {
					t.Fatalf("cell %s key %d", n.Name, key)
				}
			}
		}
	}
}
func TestRegionSubtractConservesDisjointCoverage(t *testing.T) {
	for mask := 0; mask < 256; mask++ {
		whole := Region{}
		cut := Region{Mask: protocol.ID{byte(mask)}, Value: protocol.ID{byte(mask) & 85}}
		pieces := whole.Subtract(cut)
		for key := 0; key < 256; key++ {
			id := protocol.ID{byte(key)}
			count := 0
			for _, piece := range pieces {
				if piece.Contains(id) {
					count++
				}
			}
			if cut.Contains(id) {
				count++
			}
			if count != 1 {
				t.Fatalf("mask %d key %d coverage %d", mask, key, count)
			}
		}
	}
}
func fixture(t *testing.T) (protocol.VNodeDescriptor, Genesis, TopologyDelta, TopologyDelta) {
	t.Helper()
	root := vnode("D", 1)
	j := vnode("J", 128)
	k := vnode("K", 64)
	genesis := Genesis{Cluster: "test", Holder: Holder{"D", "d", "disk-d"}}
	jh := Holder{"J", "j", "disk-j"}
	kh := Holder{"K", "k", "disk-k"}
	view := protocol.NewView(0)
	_ = view.Add(root.Name, root.ID)
	_ = view.Add(j.Name, j.ID)
	jr, _ := Cell(view, j.Name)
	outputs := []Grant{{jr, jh}}
	for _, r := range (Region{}).Subtract(jr) {
		outputs = append(outputs, Grant{r, genesis.Holder})
	}
	first := Certificate{Cluster: "test", Operation: "join-j", Previous: genesis.Token(), From: genesis.Holder, Outputs: outputs}
	jd := TopologyDelta{Certificates: []Certificate{first}, Activations: []ActivationRecord{{VNode: j, Op: Dot{"disk-j", 1}, Holder: jh, Proof: []Token{{first.Digest(), 0}}}}}
	_ = view.Add(k.Name, k.ID)
	kr, _ := Cell(view, k.Name)
	remainder := outputs[1].Region
	secondOutputs := []Grant{{kr, kh}}
	for _, r := range remainder.Subtract(kr) {
		secondOutputs = append(secondOutputs, Grant{r, genesis.Holder})
	}
	second := Certificate{Cluster: "test", Operation: "join-k", Previous: Token{first.Digest(), 1}, From: genesis.Holder, Outputs: secondOutputs}
	kd := TopologyDelta{Certificates: []Certificate{second, first}, Activations: []ActivationRecord{{VNode: k, Op: Dot{"disk-k", 1}, Dependencies: Frontier{"disk-j": 1}, Holder: kh, Proof: []Token{{second.Digest(), 0}}}}}
	return root, genesis, jd, kd
}
func replica(t *testing.T, root protocol.VNodeDescriptor, g Genesis) *TopologyReplica {
	t.Helper()
	r, e := NewTopologyReplica(root, g)
	if e != nil {
		t.Fatal(e)
	}
	return r
}
func merge(t *testing.T, r *TopologyReplica, d TopologyDelta) {
	t.Helper()
	if err := r.Merge(d); err != nil {
		t.Fatal(err)
	}
}
func TestDuplicateHistoryStillValidatesChangedFacts(t *testing.T) {
	root, g, first, next := fixture(t)
	r := replica(t, root, g)
	merge(t, r, first)
	before := r.Digest()
	merge(t, r, r.DeltaSince(nil))
	if r.Digest() != before {
		t.Fatal("duplicate history changed membership")
	}
	bad := cloneRecord(first.Activations[0])
	bad.Holder.Host = "conflicting-host"
	delta := r.DeltaSince(nil)
	delta.Activations = append(delta.Activations, bad)
	if !errors.Is(r.Merge(delta), ErrConflict) || r.Digest() != before {
		t.Fatal("known history hid equivocation or changed state on refusal")
	}
	merge(t, r, next)
	if r.Current().Len() != 3 {
		t.Fatal("a new compatible activation was skipped with duplicate history")
	}
}

func TestCRDTMergeLawsAndReverseDelivery(t *testing.T) {
	root, g, j, k := fixture(t)
	a, b := replica(t, root, g), replica(t, root, g)
	merge(t, a, j)
	merge(t, a, k)
	merge(t, b, k)
	if b.Current().Len() != 1 || len(b.Frontier()) != 0 {
		t.Fatal("causal hole was published")
	}
	merge(t, b, j)
	if !reflect.DeepEqual(a.DeltaSince(nil), b.DeltaSince(nil)) || a.Digest() != b.Digest() {
		t.Fatal("merge not commutative")
	}
	prior := a.DeltaSince(nil)
	merge(t, a, prior)
	if !reflect.DeepEqual(prior, a.DeltaSince(nil)) {
		t.Fatal("merge not idempotent")
	}
	c := replica(t, root, g)
	merge(t, c, b.DeltaSince(nil))
	merge(t, c, j)
	if !reflect.DeepEqual(c.DeltaSince(nil), a.DeltaSince(nil)) {
		t.Fatal("merge not associative")
	}
	for key := 0; key < 256; key++ {
		id := protocol.ID{byte(key)}
		if a.Current().Owner(id) != b.Current().Owner(id) {
			t.Fatal("owner divergence")
		}
	}
}
func TestCRDTPartitionHealAndDuplicateDelivery(t *testing.T) {
	root, g, j, k := fixture(t)
	a, b, c := replica(t, root, g), replica(t, root, g), replica(t, root, g)
	merge(t, a, j)
	merge(t, b, k)
	for round := 0; round < 4; round++ {
		for _, pair := range [][2]*TopologyReplica{{a, c}, {c, b}, {b, a}} {
			merge(t, pair[1], pair[0].DeltaSince(pair[1].Frontier()))
		}
	}
	if a.Digest() != b.Digest() || b.Digest() != c.Digest() {
		t.Fatal("heal did not converge")
	}
}
func TestAUTHConcurrentSuccessorAndImpersonationRejected(t *testing.T) {
	_, g, j, _ := fixture(t)
	a, _ := NewAuthority(g)
	c := j.Certificates[0]
	forged := c
	forged.From.Storage = "different-disk"
	if !errors.Is(a.Add(forged), ErrConflict) {
		t.Fatal("non-holder transferred")
	}
	if err := a.Add(c); err != nil {
		t.Fatal(err)
	}
	competing := c
	competing.Operation = "second"
	if !errors.Is(a.Add(competing), ErrConflict) {
		t.Fatal("double successor")
	}
	gap := c
	gap.Outputs = gap.Outputs[:1]
	b, _ := NewAuthority(g)
	if !errors.Is(b.Add(gap), ErrConflict) {
		t.Fatal("uncovered empty space accepted")
	}
}
func TestActivationRequiresCompleteAuthorityProof(t *testing.T) {
	root, g, j, _ := fixture(t)
	r := replica(t, root, g)
	j.Activations[0].Proof = nil
	if !errors.Is(r.Merge(j), ErrConflict) || r.Current().Len() != 1 {
		t.Fatal("unproved activation published")
	}
}
func TestFrontierDoesNotAcknowledgeSequenceHoles(t *testing.T) {
	root, g, j, _ := fixture(t)
	r := replica(t, root, g)
	j.Activations[0].Op.Sequence = 2
	merge(t, r, j)
	if r.Frontier()["disk-j"] != 0 {
		t.Fatal("frontier skipped sequence 1")
	}
	j.Activations[0].Op.Sequence = 1
	merge(t, r, j)
	if r.Frontier()["disk-j"] != 2 {
		t.Fatal("frontier did not close gap")
	}
}

func TestConcurrentActivationDotsConvergeWithoutSharedView(t *testing.T) {
	root := vnode("D", 1)
	g := Genesis{Cluster: "test", Holder: Holder{"D", "d", "disk-d"}}
	j, k := Holder{"J", "j", "disk-j"}, Holder{"K", "k", "disk-k"}
	first := Certificate{Cluster: "test", Operation: "j", Previous: g.Token(), From: g.Holder, Outputs: []Grant{{Holder: j}}}
	second := Certificate{Cluster: "test", Operation: "k", Previous: Token{first.Digest(), 0}, From: j, Outputs: []Grant{{Holder: k}}}
	// Both activations were planned with only D visible. The second token is a
	// historical authority handoff, not an activation dependency on J.
	jd := TopologyDelta{Certificates: []Certificate{first}, Activations: []ActivationRecord{{VNode: vnode("J", 128), Holder: j, Op: Dot{j.Storage, 1}, Proof: []Token{{first.Digest(), 0}}}}}
	kd := TopologyDelta{Certificates: []Certificate{second, first}, Activations: []ActivationRecord{{VNode: vnode("K", 64), Holder: k, Op: Dot{k.Storage, 1}, Proof: []Token{{second.Digest(), 0}}}}}
	a, b := replica(t, root, g), replica(t, root, g)
	merge(t, a, jd)
	merge(t, b, kd)
	if a.Digest() == b.Digest() {
		t.Fatal("fixture did not diverge")
	}
	merge(t, a, b.DeltaSince(a.Frontier()))
	merge(t, b, a.DeltaSince(b.Frontier()))
	if a.Digest() != b.Digest() || a.Current().Len() != 3 {
		t.Fatal("concurrent ADD union failed")
	}
	// Mutating an exported delta must not corrupt the replica or authority graph.
	external := a.DeltaSince(nil)
	external.Certificates[0].Outputs[0].Holder.Storage = "forged"
	if a.Digest() != b.Digest() || reflect.DeepEqual(external, a.DeltaSince(nil)) {
		t.Fatal("delta alias")
	}
}

func TestCRDT3_CurrentCannotMutateReplica(t *testing.T) {
	root, g, j, _ := fixture(t)
	r := replica(t, root, g)
	merge(t, r, j)
	before := r.DeltaSince(nil)
	view := r.Current()
	view.Remove(root.Name)
	view.Active[0].Name = "changed"
	view.Generation++
	view.Digest[0]++
	if !reflect.DeepEqual(before, r.DeltaSince(nil)) || r.Current().Len() != 2 || !r.Current().HasName(root.Name) {
		t.Fatal("mutating Current changed the replica")
	}
	if r.Digest() != Digest(r.Current().Digest) {
		t.Fatal("digest drift")
	}
}

func TestADD1_ConcurrentAddsOnlyShrinkCells(t *testing.T) {
	rng := rand.New(rand.NewSource(220926))
	for trial := 0; trial < 64; trial++ {
		ids := rng.Perm(256)[:8]
		base := protocol.NewView(0)
		current := protocol.NewView(0)
		for _, id := range ids[:3] {
			n := vnode(fmt.Sprint(id), byte(id))
			_ = base.Add(n.Name, n.ID)
			_ = current.Add(n.Name, n.ID)
		}
		target := vnode("target", byte(ids[3]))
		prepared := protocol.NewView(0)
		for _, n := range base.Active {
			_ = prepared.Add(n.Name, n.ID)
		}
		_ = prepared.Add(target.Name, target.ID)
		for _, id := range ids[4:] {
			n := vnode(fmt.Sprint(id), byte(id))
			_ = current.Add(n.Name, n.ID)
		}
		rebased := protocol.NewView(0)
		for _, n := range current.Active {
			_ = rebased.Add(n.Name, n.ID)
		}
		_ = rebased.Add(target.Name, target.ID)
		oldCell, _ := Cell(prepared, target.Name)
		newCell, _ := Cell(rebased, target.Name)
		intersection, ok := oldCell.Intersect(newCell)
		if !ok || intersection != newCell {
			t.Fatal("rebased ADD enlarged prepared cell")
		}
		for key := 0; key < 256; key++ {
			id := protocol.ID{byte(key), 17}
			if current.Owner(id) != rebased.Owner(id) && base.Owner(id) == prepared.Owner(id) {
				t.Fatalf("trial %d key %d changed outside original plan", trial, key)
			}
			for _, n := range base.Active {
				if current.Owner(id) == n.ID && base.Owner(id) != n.ID {
					t.Fatal("existing cell grew under ADD")
				}
			}
		}
	}
}

// ACT-1: an activation proves acquisition of part of its cell. A proof that
// holds one installed grant inside the cell activates the vnode while the rest
// of the cell is still held elsewhere; an empty proof, or one whose grants
// miss the cell entirely, is refused.
func TestACT1_PartialProofActivatesEmptyOrForeignProofDoesNot(t *testing.T) {
	root := vnode("D", 1)
	j := vnode("J", 128)
	genesis := Genesis{Cluster: "test", Holder: Holder{"D", "d", "disk-d"}}
	jh := Holder{"J", "j", "disk-j"}
	view := protocol.NewView(0)
	_ = view.Add(root.Name, root.ID)
	_ = view.Add(j.Name, j.ID)
	cell, _ := Cell(view, j.Name)
	// Split J's cell in two halves on its first free bit; hand over only one.
	var halves []Region
	for bit := uint8(0); bit < 96 && len(halves) == 0; bit++ {
		if cell.Mask[bit/8]&(0x80>>(bit%8)) != 0 {
			continue
		}
		for _, side := range []uint8{0, 1} {
			half := cell
			half.Mask = protocol.SetBit(half.Mask, bit, 1)
			half.Value = protocol.SetBit(half.Value, bit, side)
			halves = append(halves, half)
		}
	}
	outputs := []Grant{{halves[0], jh}}
	for _, r := range (Region{}).Subtract(halves[0]) {
		outputs = append(outputs, Grant{r, genesis.Holder})
	}
	first := Certificate{Cluster: "test", Operation: "join-j-half", Previous: genesis.Token(), From: genesis.Holder, Outputs: outputs}
	partial := TopologyDelta{Certificates: []Certificate{first}, Activations: []ActivationRecord{{VNode: j, Op: Dot{"disk-j", 1}, Holder: jh, Proof: []Token{{first.Digest(), 0}}}}}
	r := replica(t, root, genesis)
	merge(t, r, partial)
	if !r.Current().HasName("J") {
		t.Fatal("partial proof did not activate the vnode")
	}
	empty := TopologyDelta{Activations: []ActivationRecord{{VNode: vnode("K", 64), Op: Dot{"disk-k", 1}, Holder: Holder{"K", "k", "disk-k"}}}}
	if err := replica(t, root, genesis).Merge(empty); err == nil {
		t.Fatal("empty proof activated a vnode")
	}
	// A grant that lies entirely outside J's cell proves nothing about it.
	outside := (Region{}).Subtract(cell)[0]
	foreignOutputs := []Grant{{outside, jh}}
	for _, r := range (Region{}).Subtract(outside) {
		foreignOutputs = append(foreignOutputs, Grant{r, genesis.Holder})
	}
	foreign := Certificate{Cluster: "test", Operation: "join-j-foreign", Previous: genesis.Token(), From: genesis.Holder, Outputs: foreignOutputs}
	bad := TopologyDelta{Certificates: []Certificate{foreign}, Activations: []ActivationRecord{{VNode: j, Op: Dot{"disk-j", 1}, Holder: jh, Proof: []Token{{foreign.Digest(), 0}}}}}
	if err := replica(t, root, genesis).Merge(bad); err == nil {
		t.Fatal("a proof outside the cell activated the vnode")
	}
}

func testZone(id protocol.ID) protocol.ZoneKey {
	return protocol.ZoneKey{Collection: "demo", Location: "aa", ID: id}
}

func TestZONE1_HolderOfFollowsZoneTransfer(t *testing.T) {
	root, g, _, _ := fixture(t)
	jh := Holder{"J", "j", "disk-j"}
	zone := testZone(protocol.ID{200, 1})
	zt := ZoneTransfer{DataDigest: Hash("fixture frozen bytes"), Operation: "join-j", Zone: zone, From: g.Holder, To: jh, Seq: 1}
	r := replica(t, root, g)
	merge(t, r, TopologyDelta{ZoneTransfers: []ZoneTransfer{zt}})
	holder, _, err := r.HolderOf(zone.ID)
	if err != nil || holder != jh {
		t.Fatalf("holder after ZoneTransfer: %v %v", holder, err)
	}
	merge(t, r, TopologyDelta{ZoneTransfers: []ZoneTransfer{zt}})
	if holder, _, err = r.HolderOf(zone.ID); err != nil || holder != jh {
		t.Fatal("ZoneTransfer merge is not idempotent")
	}
	conflict := zt
	conflict.To = Holder{"K", "k", "disk-k"}
	if err := r.Merge(TopologyDelta{ZoneTransfers: []ZoneTransfer{conflict}}); err == nil {
		t.Fatal("conflicting To for the same (operation, zone) was accepted")
	}
}

func TestZoneTransferBatchKeepsConflictAndCollectionRules(t *testing.T) {
	root, g, _, _ := fixture(t)
	a := ZoneTransfer{DataDigest: Hash("fixture frozen bytes"), Operation: "move", Zone: protocol.ZoneKey{Collection: "alpha", Location: "aa", ID: protocol.ID{200, 1}}, From: g.Holder, To: Holder{"J", "j", "disk-j"}, Seq: 1}
	b := a
	b.Zone.Collection, b.To = "beta", Holder{"K", "k", "disk-k"}
	r := replica(t, root, g)
	batch := TopologyDelta{ZoneTransfers: []ZoneTransfer{a, b, a}}
	merge(t, r, batch)
	merge(t, r, batch)
	for _, transfer := range []ZoneTransfer{a, b} {
		holder, _, err := r.HolderOfZone(transfer.Zone)
		if err != nil || holder != transfer.To {
			t.Fatalf("collection lost its authority: holder=%v err=%v", holder, err)
		}
	}
	before := r.DeltaSince(nil)
	newZone, conflict := a, a
	newZone.Zone.Location, newZone.Zone.ID = "ab", protocol.ID{201, 1}
	conflict.Seq++
	if !errors.Is(r.Merge(TopologyDelta{ZoneTransfers: []ZoneTransfer{newZone, conflict}}), ErrConflict) {
		t.Fatal("indexed batch accepted a conflicting sequence")
	}
	if !reflect.DeepEqual(before, r.DeltaSince(nil)) {
		t.Fatal("a refused batch leaked a new zone transfer")
	}
}

func TestZONE1_HolderOfZoneIsCollectionScoped(t *testing.T) {
	root, g, _, _ := fixture(t)
	jh := Holder{"J", "j", "disk-j"}
	id := protocol.ID{200, 1}
	moved := protocol.ZoneKey{Collection: "alpha", Location: "aa", ID: id}
	kept := protocol.ZoneKey{Collection: "beta", Location: "aa", ID: id}
	r := replica(t, root, g)
	merge(t, r, TopologyDelta{ZoneTransfers: []ZoneTransfer{{DataDigest: Hash("fixture frozen bytes"), Operation: "join-j", Zone: moved, From: g.Holder, To: jh, Seq: 1}}})
	holder, _, err := r.HolderOfZone(moved)
	if err != nil || holder != jh {
		t.Fatalf("transferred collection: %v %v", holder, err)
	}
	holder, _, err = r.HolderOfZone(kept)
	if err != nil || holder != g.Holder {
		t.Fatalf("sibling collection flipped with the transferred zone: %v %v", holder, err)
	}
}

func TestZONE1_CertificateCompactsZoneTransfers(t *testing.T) {
	root, g, j, _ := fixture(t)
	jh := Holder{"J", "j", "disk-j"}
	zone := testZone(protocol.ID{200, 1})
	zt := ZoneTransfer{DataDigest: Hash("fixture frozen bytes"), Operation: "join-j", Zone: zone, From: g.Holder, To: jh, Seq: 1}
	r := replica(t, root, g)
	merge(t, r, TopologyDelta{ZoneTransfers: []ZoneTransfer{zt}})
	if len(r.DeltaSince(nil).ZoneTransfers) != 1 {
		t.Fatal("ungossiped ZoneTransfer missing from closure")
	}
	merge(t, r, j)
	if got := r.DeltaSince(nil).ZoneTransfers; len(got) != 0 {
		t.Fatalf("certificate did not compact ZoneTransfers: %d", len(got))
	}
	holder, _, err := r.HolderOf(zone.ID)
	if err != nil || holder != jh {
		t.Fatalf("after certificate HolderOf=%v err=%v", holder, err)
	}
}

func TestACT1_ParentCannotBorrowCoincidentChildZoneProof(t *testing.T) {
	parent, err := protocol.NewZoneKey("0000000000000001", "0")
	if err != nil {
		t.Fatal(err)
	}
	child, err := protocol.NewZoneKey(parent.Collection, "00")
	if err != nil || child.ID != parent.ID {
		t.Fatalf("fixture: %v", err)
	}
	root := vnode("D", 255)
	g := Genesis{Cluster: "test", Holder: Holder{"D", "d", "disk-d"}}
	h := Holder{"J", "j", "disk-j"}
	activation := ActivationRecord{VNode: protocol.VNodeDescriptor{Name: "J", ID: parent.ID}, Holder: h, Op: Dot{h.Storage, 1}, ZoneProof: []ZoneRef{parent}}
	r := replica(t, root, g)
	merge(t, r, TopologyDelta{ZoneTransfers: []ZoneTransfer{{DataDigest: Hash("fixture frozen bytes"), Operation: "child", Zone: child, From: g.Holder, To: h, Seq: 1}}, Activations: []ActivationRecord{activation}})
	if r.Current().HasName("J") {
		t.Fatal("parent activation borrowed a different zone's proof at the same address")
	}
	merge(t, r, TopologyDelta{ZoneTransfers: []ZoneTransfer{{DataDigest: Hash("fixture frozen bytes"), Operation: "parent", Zone: parent, From: g.Holder, To: h, Seq: 1}}})
	if !r.Current().HasName("J") {
		t.Fatal("matching zone proof did not activate")
	}
}

func TestACT1_ZoneProofActivates(t *testing.T) {
	root := vnode("D", 1)
	j := vnode("J", 128)
	genesis := Genesis{Cluster: "test", Holder: Holder{"D", "d", "disk-d"}}
	jh := Holder{"J", "j", "disk-j"}
	zone := testZone(j.ID)
	zt := ZoneTransfer{DataDigest: Hash("fixture frozen bytes"), Operation: "join-j", Zone: zone, From: genesis.Holder, To: jh, Seq: 1}
	good := TopologyDelta{ZoneTransfers: []ZoneTransfer{zt}, Activations: []ActivationRecord{{VNode: j, Op: Dot{"disk-j", 1}, Holder: jh, ZoneProof: []ZoneRef{zone}}}}
	r := replica(t, root, genesis)
	merge(t, r, good)
	if !r.Current().HasName("J") {
		t.Fatal("zone proof did not activate the vnode")
	}
	foreign := testZone(protocol.ID{1, 1})
	foreignZT := ZoneTransfer{DataDigest: Hash("fixture frozen bytes"), Operation: "join-j-foreign", Zone: foreign, From: genesis.Holder, To: jh, Seq: 1}
	bad := TopologyDelta{ZoneTransfers: []ZoneTransfer{foreignZT}, Activations: []ActivationRecord{{VNode: j, Op: Dot{"disk-j", 1}, Holder: jh, ZoneProof: []ZoneRef{foreign}}}}
	if err := replica(t, root, genesis).Merge(bad); err == nil {
		t.Fatal("a zone outside the cell activated the vnode")
	}
	missing := TopologyDelta{Activations: []ActivationRecord{{VNode: j, Op: Dot{"disk-j", 1}, Holder: jh, ZoneProof: []ZoneRef{zone}}}}
	pending := replica(t, root, genesis)
	if err := pending.Merge(missing); err != nil {
		t.Fatal(err)
	}
	if pending.Current().HasName("J") {
		t.Fatal("missing ZoneTransfer published the activation")
	}
}

func TestACT1_CompactedZoneProofSurvivesOnwardTransfer(t *testing.T) {
	root, genesis, first, _ := fixture(t)
	activation := first.Activations[0]
	zone, err := protocol.NewZoneKey("0AABCDEFGH123456", protocol.EncodeName(activation.VNode.ID))
	if err != nil {
		t.Fatal(err)
	}
	activation.Proof = nil
	activation.ZoneProof = []ZoneRef{zone}
	grant := first.Certificates[0].Outputs[0]
	other := Holder{"K", "k", "disk-k"}
	onward := Certificate{Cluster: genesis.Cluster, Operation: "onward", Previous: Token{first.Certificates[0].Digest(), 0}, From: grant.Holder, Outputs: []Grant{{Region: grant.Region, Holder: other}}}
	r := replica(t, root, genesis)
	merge(t, r, TopologyDelta{Certificates: first.Certificates, Activations: []ActivationRecord{activation}})
	merge(t, r, TopologyDelta{Certificates: []Certificate{onward}})
	rebuilt := replica(t, root, genesis)
	merge(t, rebuilt, r.DeltaSince(nil))
	if !rebuilt.Current().HasName(activation.VNode.Name) {
		t.Fatal("replaying history forgot an activation after its proof zone moved onward")
	}
	if rebuilt.Digest() != r.Digest() || !reflect.DeepEqual(rebuilt.Frontier(), r.Frontier()) {
		t.Fatal("rebuilding changed membership or its causal frontier")
	}
	holder, _, err := rebuilt.HolderOf(zone.ID)
	if err != nil || holder != other {
		t.Fatalf("historical activation must not restore write authority: holder=%v err=%v", holder, err)
	}
}

func TestACT1_CertificateReadiesCompactedZoneProof(t *testing.T) {
	root, g, join, _ := fixture(t)
	j := vnode("J", 128)
	jh := Holder{"J", "j", "disk-j"}
	zone := testZone(j.ID)
	restart := replica(t, root, g)
	merge(t, restart, TopologyDelta{
		Certificates: join.Certificates,
		Activations:  []ActivationRecord{{VNode: j, Op: Dot{"disk-j", 1}, Holder: jh, ZoneProof: []ZoneRef{zone}}},
	})
	if !restart.Current().HasName("J") {
		t.Fatal("region certificate did not ready a compacted zone-proof activation")
	}
}

// A point flip must commit to one frozen payload before it can route writes.
func TestZoneTransferRequiresImmutableDataCommitment(t *testing.T) {
	root, g, _, _ := fixture(t)
	proof := ZoneTransfer{Operation: "sealed", Zone: testZone(protocol.ID{200, 1}), From: g.Holder, To: Holder{"J", "j", "disk-j"}, Seq: 1, DataDigest: Hash("original records and receipts")}
	for _, change := range []string{"missing", "different"} {
		t.Run(change, func(t *testing.T) {
			r := replica(t, root, g)
			if change == "different" {
				merge(t, r, TopologyDelta{ZoneTransfers: []ZoneTransfer{proof}})
			}
			before := r.DeltaSince(nil)
			altered := proof
			if change == "missing" {
				altered.DataDigest = Digest{}
			} else {
				altered.DataDigest = Hash("different records or receipts")
			}
			if !errors.Is(r.Merge(TopologyDelta{ZoneTransfers: []ZoneTransfer{altered}}), ErrConflict) {
				t.Fatal("accepted invalid data commitment")
			}
			if !reflect.DeepEqual(before, r.DeltaSince(nil)) {
				t.Fatal("rejection changed authority")
			}
		})
	}
}
