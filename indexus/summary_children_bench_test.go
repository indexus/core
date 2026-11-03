package indexus

import "testing"

var summaryChildrenSink *summaryZone

func BenchmarkSummaryUnaryChild(b *testing.B) {
	contribution := summaryContribution{revision: 1, value: NewAbelian(1, []float64{1, 2, 3, 4, 5})}
	b.ReportAllocs()
	for b.Loop() {
		zone := new(summaryZone)
		acceptChild(zone, "abcdefghijklmnop", contribution)
		zone.recompute()
		summaryChildrenSink = zone
	}
}
