package benchmark

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/mesh"
)

// A write that reaches a node during a join must not bounce between the XOR
// owner (grant not yet installed) and the durable holder. Handle applies on
// durable authority or forwards along the authority chain, so no write may
// spend dozens of hops, and the applier folds its delta exactly once.
func TestJoinDoesNotBounceWritesBetweenHolders(t *testing.T) {
	c := testConfig()
	c.Profile, c.Items, c.JoinAt = "adversarial", 3000, 1500
	c.Nodes, c.Machines, c.LatencyMS, c.UpdateSeconds, c.Summaries = 4, 2, 1, .5, true
	c.Rates = []float64{3000, 6000}
	c.Workers, c.Writers, c.Queue, c.DrainSeconds = 32, 4, 8192, 20
	d, e := Generate(c)
	if e != nil {
		t.Fatal(e)
	}
	dir := filepath.Join(t.TempDir(), "run")
	r, e := Run(context.Background(), c, d, dir)
	if e != nil {
		t.Fatal(e)
	}
	if r.Classification != "pass" || r.SummaryMismatches != 0 {
		t.Fatalf("class=%s mismatches=%d audit=%v ops=%v", r.Classification, r.SummaryMismatches, r.AuditErrors, r.OperationalErrors)
	}
	// A write that bounced between holders arrives with a deep hop count; a
	// healthy forward reaches the durable holder in one or two hops.
	if r.MaxWriteHops > 3 {
		t.Fatalf("writes forwarded %d hops: bouncing between holders (writes=%d acks=%d)", r.MaxWriteHops, r.WriteCalls, r.ACK)
	}
}

// The applier's marker never survives a relay, whatever the transport does.
func TestAppliedLocallyDoesNotCrossTheWire(t *testing.T) {
	raw, err := json.Marshal(mesh.Response{Applied: true, AppliedLocally: true})
	if err != nil {
		t.Fatal(err)
	}
	var decoded mesh.Response
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.AppliedLocally || !decoded.Applied {
		t.Fatalf("decoded=%+v", decoded)
	}
}
