package benchmark

import (
	"context"
	"math"
	"testing"

	"github.com/indexus/go-indexus-core/indexus"
	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/storage"
)

func TestSummaryOracleRequiresExactIntegerSumsAndFiniteValues(t *testing.T) {
	want := &expectedAggregate{}
	want.add([]float64{1e9, 1.25})
	want.add([]float64{3, 2.5})
	if !abelianClose(want, indexus.NewAbelian(2, []float64{1e9 + 3, 3.75})) {
		t.Fatal("valid sum rejected")
	}
	for _, metrics := range [][]float64{{1e9 + 4, 3.75}, {1e9 + 3, math.NaN()}, {1e9 + 3, math.Inf(1)}} {
		if abelianClose(want, indexus.NewAbelian(2, metrics)) {
			t.Fatalf("incorrect sum accepted: %v", metrics)
		}
	}
	compensated := &expectedAggregate{}
	for _, x := range []float64{1e16, 1, -1e16} {
		compensated.add([]float64{x})
	}
	if compensated.Metrics()[0] != 1 {
		t.Fatal("oracle lost cancellation residue")
	}
}

func TestSummaryAuditIncludesDeletedPrefixes(t *testing.T) {
	c := testConfig()
	c.Nodes, c.JoinAt, c.Items, c.Summaries = 1, 0, 1, true
	d, _ := Generate(c)
	fixture := writtenSummaryFixture(t, c, d)
	if err := fixture.nodes()[0].Update(); err != nil {
		t.Fatal(err)
	}
	removed := d.Records[0]
	removed.Deleted = true
	// Bypass the derived summary intentionally: this leaves stale positive totals.
	if _, err := fixture.services()[0].Store.Write("delete-without-fold", removed); err != nil {
		t.Fatal(err)
	}
	dirty := Result{}
	summaryAudit(fixture, &dirty, d.Records)
	if dirty.SummaryMismatches == 0 {
		t.Fatal("deleted-only branch escaped the audit")
	}
	missing := storage.Record{Collection: removed.Collection, Location: "zz", ID: "never-applied"}
	expected := expectedSummaries([]storage.Record{{Collection: missing.Collection, Location: missing.Location, Deleted: true}})
	if len(expected) != 3 || expected[summaryKey{missing.Collection, "zz"}].Count() != 0 {
		t.Fatal("zero-valued prefixes omitted")
	}
}

func TestRootAgreementRejectsCompensatingCollectionErrors(t *testing.T) {
	c := testConfig()
	c.Nodes, c.JoinAt, c.Items, c.Summaries = 1, 0, 2, true
	d, _ := Generate(c)
	d.Records[1].Collection = "0000000000000001"
	fixture := writtenSummaryFixture(t, c, d)
	if err := fixture.nodes()[0].Update(); err != nil {
		t.Fatal(err)
	}
	roots := map[string]*expectedAggregate{}
	for _, r := range d.Records {
		if roots[r.Collection] == nil {
			roots[r.Collection] = &expectedAggregate{}
		}
		roots[r.Collection].add(r.Metrics)
	}
	collections := datasetCollections(d)
	rows, conflicts, mismatches := rootAgreement(fixture.nodes(), collections, roots)
	if rows != 2 || conflicts != 0 || mismatches != 0 {
		t.Fatalf("clean roots: %d %d %d", rows, conflicts, mismatches)
	}
	// Keep the same global expected count, but move one expected row to the
	// other collection. A test of only the global count would accept this.
	roots[collections[0]] = &expectedAggregate{}
	roots[collections[1]].count = 2
	rows, conflicts, mismatches = rootAgreement(fixture.nodes(), collections, roots)
	if rows != 2 || conflicts != 0 || mismatches != 2 {
		t.Fatalf("compensating roots escaped: %d %d %d", rows, conflicts, mismatches)
	}
}

func TestSelfContributionCannotCreateNeverAppliedPrefixes(t *testing.T) {
	c := testConfig()
	c.Nodes, c.JoinAt, c.Items, c.Summaries = 1, 0, 1, true
	_, fixture, err := openMesh(c, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeMesh(fixture) })
	missing := storage.Record{Collection: "0000000000000001", Location: "zz", ID: "never-applied"}
	contribution := mesh.Contribution{Collection: missing.Collection, Location: missing.Location, Revision: 1, Holder: fixture.services()[0].Self, Count: 1, Metrics: []float64{7}}
	if _, err := fixture.nodes()[0].MeshData(context.Background(), mesh.Request{Kind: mesh.KindSummaryContribute, Contributions: []mesh.Contribution{contribution}}); err != nil {
		t.Fatal(err)
	}
	audit := Result{}
	summaryAudit(fixture, &audit, []storage.Record{missing})
	if audit.SummaryChecked != 3 || audit.SummaryMismatches != 0 {
		t.Fatalf("self contribution created phantom data: %+v", audit)
	}
}
