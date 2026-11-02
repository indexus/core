package benchmark

import (
	"context"
	"math"
	"path/filepath"
	"testing"
)

func TestPostLoadWindowKeepsPolicyAndObservationsActive(t *testing.T) {
	c := testConfig()
	c.Items, c.Nodes, c.JoinAt = 48, 1, 0
	c.Rates = []float64{100000}
	c.Workers, c.Writers, c.Queue = 16, 2, 128
	c.Summaries, c.Machines, c.UpdateSeconds = true, 1, .02
	c.ItemsPerVNode, c.MaxVNodesPerMachine, c.MaxMachines, c.ScaleSeconds = 12, 4, 1, .2
	c.PostLoadSeconds = 1
	d, err := Generate(c)
	if err != nil {
		t.Fatal(err)
	}
	r, err := Run(context.Background(), c, d, filepath.Join(t.TempDir(), "run"))
	if err != nil {
		t.Fatal(err)
	}
	if r.Classification != "pass" || r.ACK != c.Items {
		t.Fatalf("class=%s ack=%d errors=%v/%v", r.Classification, r.ACK, r.AuditErrors, r.OperationalErrors)
	}
	if elapsed := r.PostLoadEndSeconds - r.PostLoadStartSeconds; elapsed < .95 {
		t.Fatalf("window ended early: %fs", elapsed)
	}
	if r.PostLoadEndVNodes <= r.PostLoadStartVNodes {
		t.Fatalf("policy did not grow during post-load: %d -> %d", r.PostLoadStartVNodes, r.PostLoadEndVNodes)
	}
	samples := 0
	for _, s := range r.Samples {
		if s.Scope == "mesh" && s.Phase == "post-load" {
			samples++
			if s.Scheduled != c.Items || s.ACK != c.Items || s.Machines != 1 {
				t.Fatalf("post-load changed workload or lost machine observation: %+v", s)
			}
		}
	}
	if samples < 2 {
		t.Fatalf("only %d post-load samples", samples)
	}
}

func TestPostLoadWindowBounds(t *testing.T) {
	for _, seconds := range []float64{-1, math.NaN(), math.Inf(1), 86401} {
		c := testConfig()
		c.PostLoadSeconds = seconds
		if c.Validate() == nil {
			t.Fatalf("accepted window %v", seconds)
		}
	}
}
