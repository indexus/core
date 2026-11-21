package mesh

import (
	"context"
	"fmt"
	"testing"

	"github.com/indexus/go-indexus-core/internal/storage"
)

// Keep producing a sibling after each install, beyond the two discovery
// passes. Closing the region must not turn those later warm copies into a
// regional write freeze.
func TestLateZoneWavesCopyBeforeRegionalFence(t *testing.T) {
	t.Parallel()
	net, source, target := streamFixture(t, 1)
	waves := 0
	net.before = func(request Request) error {
		if request.Kind != "preload" || len(request.Transfer.Snapshots) == 0 {
			return nil
		}
		state, err := source.Store.CausalState()
		if err != nil {
			return err
		}
		if state.Transfers[request.Transfer.Certificate.Operation].Frozen {
			return fmt.Errorf("late lot copied after regional fence")
		}
		return nil
	}
	net.after = func(request Request) error {
		if request.Kind != "install-zone" || waves == 5 {
			return nil
		}
		waves++
		r := storage.Record{
			Collection: "collection-00000", Location: "a" + string(rune('a'+waves)),
			ID: fmt.Sprintf("late-%d", waves), Metrics: []float64{1},
		}
		_, err := source.Store.Write(r.ID, r)
		return err
	}
	if err := target.Join(context.Background()); err != nil {
		t.Fatal(err)
	}
	if waves != 5 {
		t.Fatalf("only %d new-zone waves exercised", waves)
	}
	rows, err := target.Query(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	for _, snap := range rows {
		for _, r := range snap.Records {
			seen[r.ID]++
		}
	}
	for i := 1; i <= waves; i++ {
		if seen[fmt.Sprintf("late-%d", i)] != 1 {
			t.Fatalf("late ACK %d missing or duplicated", i)
		}
	}
}
