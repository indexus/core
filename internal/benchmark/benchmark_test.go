package benchmark

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/indexus/go-indexus-core/internal/cluster"
	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

func testConfig() Config {
	return Config{Profile: "optimistic", Seed: 22, Items: 32, Rates: []float64{100, 300}, Nodes: 2, JoinAt: 16, Capacity: 1 << 24, Workers: 2, Writers: 2, Queue: 64, StorageMode: "logical-batch", BatchMS: 2, DrainSeconds: 10, SampleSeconds: .02}
}
func TestDatasetDeterminismAndEmpiricalCSV(t *testing.T) {
	c := testConfig()
	a, e := Generate(c)
	if e != nil {
		t.Fatal(e)
	}
	b, e := Generate(c)
	if e != nil {
		t.Fatal(e)
	}
	if !reflect.DeepEqual(a, b) || a.Digest() != b.Digest() {
		t.Fatal("workload is not reproducible")
	}
	c.Seed++
	b, _ = Generate(c)
	if b.Digest() == a.Digest() {
		t.Fatal("seed has no effect")
	}
	csv := filepath.Join(t.TempDir(), "density.csv")
	if e = os.WriteFile(csv, []byte("lat,lng,time\n48,2,0\n48,2,1\n35,139,2\n"), 0600); e != nil {
		t.Fatal(e)
	}
	c.Profile = "pessimistic"
	c.DensityCSV = csv
	d, e := Generate(c)
	if e != nil {
		t.Fatal(e)
	}
	if d.SourceSHA256 == "" {
		t.Fatal("missing source fingerprint")
	}
	for _, r := range d.Records {
		if r.Location != location(point{48, 2}) && r.Location != location(point{35, 139}) {
			t.Fatal("CSV sample escaped empirical support")
		}
	}
	if e = os.WriteFile(csv, []byte("lat,lng\nNaN,2\n"), 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = Generate(c); e == nil {
		t.Fatal("invalid coordinate accepted")
	}
}

func TestLocationUsesComplete96BitZoneID(t *testing.T) {
	location := location(point{48.8566, 2.3522})
	if len(location) != 16 {
		t.Fatalf("location length=%d want 16 BASE64 characters", len(location))
	}
	first, err := protocol.ZoneID("0AABCDEFGH123456", location)
	if err != nil {
		t.Fatal(err)
	}
	second, err := protocol.ZoneID("zzzzzzzzzzzzzzzz", location)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := protocol.DecodeVnodeID(location)
	if err != nil {
		t.Fatal(err)
	}
	if first != second || first != protocol.FromSlice(decoded) {
		t.Fatal("full location did not occupy the complete 96-bit ZoneID")
	}
	c := testConfig()
	c.JoinAt = 0
	dataset, err := Generate(c)
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range dataset.Records {
		if len(record.Collection) != 16 || len(record.Location) != 16 {
			t.Fatalf("record identity is not 96+96 bits: collection=%q location=%q", record.Collection, record.Location)
		}
		if _, err := protocol.DecodeVnodeID(record.Collection); err != nil {
			t.Fatalf("collection is not a 96-bit BASE64 id: %v", err)
		}
	}
}

func TestDurableLoadProfilesConserveACKsAcrossJoin(t *testing.T) {
	for _, profile := range []string{"optimistic", "normal", "adversarial"} {
		t.Run(profile, func(t *testing.T) {
			c := testConfig()
			c.Profile = profile
			d, e := Generate(c)
			if e != nil {
				t.Fatal(e)
			}
			dir := filepath.Join(t.TempDir(), "run")
			r, e := Run(context.Background(), c, d, dir)
			if e != nil {
				t.Fatal(e)
			}
			if r.Classification != "pass" || r.ACK != c.Items {
				t.Fatalf("class=%s ack=%d rejected=%d audit=%v operations=%v", r.Classification, r.ACK, r.Rejected, r.AuditErrors, r.OperationalErrors)
			}
			if r.WriterDirect+r.WriterForwarded != uint64(r.ACK) || r.WriterRefreshes < uint64(c.Writers) {
				t.Fatalf("writer routing direct=%d forwarded=%d refresh=%d", r.WriterDirect, r.WriterForwarded, r.WriterRefreshes)
			}
			var integrated, previous float64
			for _, sample := range r.Samples {
				if sample.Scope == "mesh" {
					integrated += sample.OfferedRPS * (sample.Seconds - previous)
					previous = sample.Seconds
				}
			}
			if math.Abs(integrated-float64(c.Items)) > 1e-6 {
				t.Fatalf("arrival curves lost operations: %g != %d", integrated, c.Items)
			}
			for _, name := range []string{"dataset.json", "config.json", "events.jsonl", "result.json", "samples.csv", "report.html"} {
				if info, e := os.Stat(filepath.Join(dir, name)); e != nil || info.Size() == 0 {
					t.Fatalf("missing artifact %s: %v", name, e)
				}
			}
			if _, e = Run(context.Background(), c, d, dir); e == nil {
				t.Fatal("overwrote previous evidence")
			}
		})
	}
}

// Summaries mode drives indexus.Node on simulated machines. Every prefix of
// the derived tree must equal the authoritative records once the root
// converged, without the former all-to-all inventory sweep.
func TestSummariesConvergeAcrossMachinesAndJoin(t *testing.T) {
	for _, profile := range []string{"optimistic", "adversarial"} {
		t.Run(profile, func(t *testing.T) {
			c := testConfig()
			c.Profile, c.Items, c.JoinAt = profile, 96, 48
			c.Nodes, c.Machines, c.LatencyMS, c.UpdateSeconds, c.Summaries = 4, 2, 1, .2, true
			c.Rates = []float64{200, 400}
			d, e := Generate(c)
			if e != nil {
				t.Fatal(e)
			}
			r, e := Run(context.Background(), c, d, filepath.Join(t.TempDir(), "run"))
			if e != nil {
				t.Fatal(e)
			}
			if r.Classification != "pass" || r.ACK != c.Items {
				t.Fatalf("class=%s ack=%d audit=%v operations=%v", r.Classification, r.ACK, r.AuditErrors, r.OperationalErrors)
			}
			if r.SummaryConvergedSeconds < 0 || r.SummaryChecked == 0 || r.SummaryMismatches != 0 {
				t.Fatalf("converged=%.2fs checked=%d mismatches=%d", r.SummaryConvergedSeconds, r.SummaryChecked, r.SummaryMismatches)
			}
			if r.InventoryCalls != 0 {
				t.Fatalf("summaries used %d inventory sweeps", r.InventoryCalls)
			}
			if r.SummaryContributes == 0 || r.CrossMachineCalls == 0 {
				t.Fatalf("no push traffic observed: contributes=%d cross=%d", r.SummaryContributes, r.CrossMachineCalls)
			}
		})
	}
}

func TestSummaryOracleDetectsDrift(t *testing.T) {
	c := testConfig()
	c.Nodes, c.JoinAt, c.Items, c.Summaries = 1, 0, 3, true
	d, _ := Generate(c)
	fixture := writtenSummaryFixture(t, c, d)
	// The first Update folds the written zones into their ancestors (and runs
	// the startup inventory fold).
	if e := fixture.nodes()[0].Update(); e != nil {
		t.Fatal(e)
	}
	clean := Result{}
	summaryAudit(fixture, &clean, d.Records)
	if clean.SummaryMismatches != 0 || clean.SummaryChecked == 0 {
		t.Fatalf("clean tree reported %d mismatches over %d keys: %v", clean.SummaryMismatches, clean.SummaryChecked, clean.AuditErrors)
	}
	bypassSummaryDelta(t, fixture, d)
	dirty := Result{}
	summaryAudit(fixture, &dirty, d.Records)
	if dirty.SummaryMismatches == 0 {
		t.Fatal("oracle missed a derived tree that disagrees with durable records")
	}
}

func TestSummaryInventoryFoldRepairsDrift(t *testing.T) {
	c := testConfig()
	c.Nodes, c.JoinAt, c.Items, c.Summaries = 1, 0, 3, true
	d, _ := Generate(c)
	fixture := writtenSummaryFixture(t, c, d)
	bypassSummaryDelta(t, fixture, d)
	if e := fixture.nodes()[0].Update(); e != nil {
		t.Fatal(e)
	}
	repaired := Result{}
	summaryAudit(fixture, &repaired, d.Records)
	if repaired.SummaryMismatches != 0 || repaired.SummaryChecked == 0 {
		t.Fatalf("inventory fold did not repair the tree: %v", repaired.AuditErrors)
	}
}

func writtenSummaryFixture(t *testing.T, c Config, d Dataset) *meshNodes {
	t.Helper()
	_, fixture, e := openMesh(c, t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { closeMesh(fixture) })
	ctx := context.Background()
	for i, record := range d.Records {
		if _, e := fixture.nodes()[0].MeshData(ctx, mesh.Request{Kind: "write", RequestID: fmt.Sprint(i), Record: &record}); e != nil {
			t.Fatal(e)
		}
	}
	return fixture
}

// bypassSummaryDelta changes a record in the store without going through the
// node, so no summary delta is folded.
func bypassSummaryDelta(t *testing.T, fixture *meshNodes, d Dataset) {
	t.Helper()
	drift := d.Records[0]
	drift.Metrics = []float64{999}
	if _, e := fixture.services()[0].Store.Write(0, "bypass", drift); e != nil {
		t.Fatal(e)
	}
}

func TestDiskPressureIsNotAutomaticallyABug(t *testing.T) {
	c := testConfig()
	c.Nodes = 1
	c.JoinAt = 0
	c.Capacity = 512
	c.Items = 8
	d, e := Generate(c)
	if e != nil {
		t.Fatal(e)
	}
	r, e := Run(context.Background(), c, d, filepath.Join(t.TempDir(), "run"))
	if e != nil {
		t.Fatal(e)
	}
	if r.Classification != "saturation_candidate" || r.Rejected == 0 || len(r.AuditErrors) > 0 {
		t.Fatalf("class=%s ack=%d rejected=%d audit=%v operations=%v", r.Classification, r.ACK, r.Rejected, r.AuditErrors, r.OperationalErrors)
	}
	if !strings.HasPrefix(Diagnose(r, r), "persistent_pressure") {
		t.Fatal("slower full disk misdiagnosed")
	}
}
func TestAuditScopesRecordIDToCollectionAndZone(t *testing.T) {
	c := testConfig()
	c.Nodes, c.Items, c.JoinAt = 1, 3, 0
	d, err := Generate(c)
	if err != nil {
		t.Fatal(err)
	}
	for i := range d.Records {
		d.Records[i].ID = "shared-id"
	}
	d.Records[0].Location, d.Records[1].Location = "W000000000000000", "m000000000000000"
	d.Records[1].Collection = d.Records[0].Collection
	d.Records[2].Collection, d.Records[2].Location = "zzzzzzzzzzzzzzzz", d.Records[0].Location
	r, err := Run(context.Background(), c, d, filepath.Join(t.TempDir(), "run"))
	if err != nil {
		t.Fatal(err)
	}
	if r.Classification != "pass" || r.ACK != 3 || len(r.AuditErrors) != 0 {
		t.Fatalf("independent record identities collided in the oracle: class=%s ack=%d audit=%v", r.Classification, r.ACK, r.AuditErrors)
	}
}

func TestAuditDetectsAcknowledgedPayloadLoss(t *testing.T) {
	c := testConfig()
	c.Nodes = 1
	c.JoinAt = 0
	c.Items = 1
	d, _ := Generate(c)
	_, fixture, e := openMesh(c, t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	defer closeMesh(fixture)
	nodes := fixture.services()
	wanted := d.Records[0]
	if _, e = nodes[0].Store.Write(0, "ack", wanted); e != nil {
		t.Fatal(e)
	}
	bad := wanted
	bad.Metrics = []float64{999}
	if _, e = nodes[0].Store.Write(0, "injected-bug", bad); e != nil {
		t.Fatal(e)
	}
	r := Result{}
	audit(nodes, map[recordIdentity]cluster.Record{recordKey(wanted): wanted}, d, &r)
	if len(r.AuditErrors) == 0 {
		t.Fatal("oracle failed to detect corrupted acknowledged state")
	}
}
func TestSlowReplayNeverErasesSafetyFailure(t *testing.T) {
	fast := Result{DatasetSHA256: "same", Classification: "bug"}
	slow := Result{DatasetSHA256: "same", Classification: "pass"}
	if !strings.HasPrefix(Diagnose(fast, slow), "bug:") {
		t.Fatal("timing bug relabeled saturation")
	}
	slow.DatasetSHA256 = "different"
	if !strings.HasPrefix(Diagnose(fast, slow), "invalid_replay:") {
		t.Fatal("different workload compared")
	}
}
