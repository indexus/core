package indexus

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestPublishedSummaryValuesRemainImmutableOnDirectDelta(t *testing.T) {
	z := &summaryZone{owned: true, direct: NewAbelian(1, []float64{12})}
	z.recompute()
	published := z.total
	if !z.applyDelta(1, NewAbelian(1, []float64{3}), nil) {
		t.Fatal("delta refused")
	}
	z.recompute()
	if published.Count() != 1 || published.Metric(0) != 12 {
		t.Fatal("published total mutated")
	}
	if z.total.Count() != 2 || z.total.Metric(0) != 15 {
		t.Fatal(z.total)
	}
	child := localContributionValue(z.total)
	parent := &summaryZone{owned: true, children: []*summaryZone{{prefix: "a", total: child}}}
	parent.recompute()
	held := parent.total
	z.applyDelta(2, NewAbelian(1, []float64{4}), nil)
	z.recompute()
	if held.Count() != 2 || held.Metric(0) != 15 {
		t.Fatal("retained child mutated")
	}
}
func TestSharedUnarySummaryMatchesWireCorrectionAndMetricWidths(t *testing.T) {
	a := NewAbelian(0, nil)
	for _, v := range []float64{1e16, 1, -1e16} {
		a.Sum(NewAbelian(1, []float64{v}))
	}
	local := localContributionValue(a)
	wire := NewAbelian(a.Count(), append([]float64(nil), a.Metrics()...))
	if !local.IsEqual(wire) {
		t.Fatal("local contribution differs from wire")
	}
	z := &summaryZone{owned: true, direct: NewAbelian(0, []float64{0, 0, 0}), children: []*summaryZone{{prefix: "a", total: local}}}
	z.recompute()
	expected := NewAbelian(0, nil)
	expected.Sum(z.direct)
	expected.Sum(wire)
	if !z.total.IsEqual(expected) {
		t.Fatal("lost metric width or compensation")
	}
}

// A waiting maintenance/first-read caller must be cancellable even when another
// goroutine already owns the inventory rebuild.
func TestInventoryRebuildWaitHonorsCancellation(t *testing.T) {
	n := newNodeOn(t, 5000)
	n.mesh.inventoryMu.Lock()
	defer n.mesh.inventoryMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, err := n.meshFoldOnAuthorityChangeContext(ctx, false); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}
