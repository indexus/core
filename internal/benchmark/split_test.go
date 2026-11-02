package benchmark

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/protocol"
)

// The bench's split policy must obey HOT-1: the joiner's cell lies inside the
// donor's cell, so no other vnode loses a key. A fork below the guard bit is
// refused by ValidatePlan even when it would donate closest to half the rows.
func TestSplitIDRespectsGuardAndValidatesPlan(t *testing.T) {
	view := protocol.NewView(1)
	donor := protocol.VNodeDescriptor{Name: "donor", ID: protocol.ID{0x80, 0x00, 1}}
	// A neighbour sharing the donor's first 12 bits makes the guard 13.
	neighbour := protocol.VNodeDescriptor{Name: "near", ID: protocol.ID{0x80, 0x08, 1}}
	far := protocol.VNodeDescriptor{Name: "far", ID: protocol.ID{0x00, 0x00, 1}}
	for _, v := range []protocol.VNodeDescriptor{donor, neighbour, far} {
		if err := view.Add(v.Name, v.ID); err != nil {
			t.Fatal(err)
		}
	}
	// Donor zones spread across bits 8..20 so shallow forks look attractive.
	var zones []zoneWeight
	for i := 0; i < 64; i++ {
		id := donor.ID
		id[1] = byte(i) // varies bits 8..15 (bit 12 stays 0 for i<16: keep inside the donor's cell)
		id[2] = byte(i * 3)
		if view.Owner(id) != donor.ID {
			continue
		}
		zones = append(zones, zoneWeight{id: id, rows: 100})
	}
	if len(zones) < 8 {
		t.Fatalf("fixture has too few donor zones: %d", len(zones))
	}
	owned, examined, nonEmpty, balanced := splitBitDiagnostics(view, donor, zones)
	if owned != len(zones) || examined == 0 || nonEmpty == 0 || balanced == 0 || balanced > nonEmpty {
		t.Fatalf("split diagnostics owned=%d examined=%d nonempty=%d balanced=%d", owned, examined, nonEmpty, balanced)
	}
	id, fork, guard, donate, _, err := splitID(view, donor, zones)
	if err != nil {
		t.Fatal(err)
	}
	if guard != int(protocol.Guard(view, donor.ID)) || fork < guard {
		t.Fatalf("fork %d below guard %d", fork, guard)
	}
	plan := protocol.TopologyPlan{BaseDigest: view.Digest, Donor: donor.ID, Add: []protocol.VNodeDescriptor{{ID: id, Name: protocol.EncodeName(id)}}, Reason: protocol.ReasonHotSplit}
	validated, err := protocol.ValidatePlan(view, plan, nil)
	if err != nil {
		t.Fatalf("chosen split rejected by the protocol: %v", err)
	}
	// Every zone of every vnode keeps its owner unless the owner was the donor.
	for _, v := range view.Active {
		for i := 0; i < 256; i++ {
			z := v.ID
			z[5] = byte(i)
			if view.Owner(z) != v.ID {
				continue
			}
			if validated.Next.Owner(z) != v.ID && v.ID != donor.ID {
				t.Fatalf("zone of %s stolen by the split", v.Name)
			}
		}
	}
	if donate <= 0 {
		t.Fatalf("split donates nothing: %d", donate)
	}
}

func TestSplitIDPreservesFutureDepthOnEquallyBalancedForks(t *testing.T) {
	view := protocol.NewView(1)
	donor := protocol.VNodeDescriptor{Name: "donor", ID: protocol.ID{0, 1}}
	if err := view.Add(donor.Name, donor.ID); err != nil {
		t.Fatal(err)
	}
	var zones []zoneWeight
	for _, at10 := range []uint8{0, 1} {
		for _, at95 := range []uint8{0, 1} {
			id := donor.ID
			id = protocol.SetBit(id, 10, at10)
			id = protocol.SetBit(id, 95, at95)
			zones = append(zones, zoneWeight{id: id, rows: 10})
		}
	}
	_, fork, _, _, _, err := splitID(view, donor, zones)
	if err != nil {
		t.Fatal(err)
	}
	if fork != 10 {
		t.Fatalf("equally balanced split used deep bit %d, want shallow bit 10", fork)
	}
}

// A live scaling run on simulated machines: every spawn is validated donor-only
// and, once observed after its join, must show no rows leaving another vnode.
func TestScalingSpawnsAreDonorOnly(t *testing.T) {
	c := testConfig()
	c.Profile, c.Items, c.JoinAt = "optimistic", 12000, 0
	c.Nodes, c.Machines, c.LatencyMS, c.UpdateSeconds, c.Summaries = 3, 3, 1, .5, true
	c.ItemsPerVNode, c.MaxVNodesPerMachine, c.MaxMachines, c.ScaleSeconds = 1500, 3, 4, .5
	c.Rates = []float64{4000}
	c.Workers, c.Writers, c.Queue, c.DrainSeconds, c.SampleSeconds, c.Capacity = 32, 3, 16384, 30, .25, 1<<30
	d, e := Generate(c)
	if e != nil {
		t.Fatal(e)
	}
	r, e := Run(context.Background(), c, d, filepath.Join(t.TempDir(), "run"))
	if e != nil {
		t.Fatal(e)
	}
	if r.Classification != "pass" || r.SummaryMismatches != 0 {
		t.Fatalf("class=%s ack=%d/%d rejected=%d unavailable=%d unexpected=%d load=%.2fs vnodes=%d mismatches=%d audit=%v ops=%v", r.Classification, r.ACK, c.Items, r.Rejected, r.Transient, r.Unexpected, r.LoadSeconds, r.FinalVNodes, r.SummaryMismatches, r.AuditErrors, r.OperationalErrors)
	}
	spawned := 0
	for _, s := range r.Spawns {
		if s.Error != "" || s.NoCapacity {
			continue
		}
		spawned++
		if s.ForkBit < s.GuardBit {
			t.Fatalf("spawn %s forked at %d below guard %d", s.Name, s.ForkBit, s.GuardBit)
		}
		if s.StolenRows > 0 {
			t.Fatalf("spawn %s (donor %s, fork %d guard %d) took %d rows from vnodes other than its donor: before=%v after=%v", s.Name, s.Donor, s.ForkBit, s.GuardBit, s.StolenRows, s.Before, s.After)
		}
	}
	if spawned == 0 {
		t.Fatalf("no vnode was spawned: %+v", r.Spawns)
	}
	if r.FinalVNodes != c.Nodes+spawned {
		t.Fatalf("final vnodes %d, expected %d", r.FinalVNodes, c.Nodes+spawned)
	}
}
