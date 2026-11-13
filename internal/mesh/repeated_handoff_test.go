package mesh

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/storage"
)

func TestPreviouslyInstalledZoneCannotBypassNextHandoffFence(t *testing.T) {
	net, nodes := meshFixture(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	row := storage.Record{Collection: "Probe00000000000", Location: "m", ID: "seed", Metrics: []float64{1}}
	if _, err := nodes[0].Handle(ctx, Request{Kind: "write", RequestID: "seed", Record: &row}); err != nil {
		t.Fatal(err)
	}
	if err := nodes[1].Join(ctx); err != nil {
		t.Fatal(err)
	}
	var probed atomic.Bool
	net.before = func(request Request) error {
		if probed.Load() || request.Kind != "preload" || request.Transfer == nil || request.Transfer.Certificate.From != nodes[1].Self {
			return nil
		}
		state, err := nodes[1].Store.CausalState()
		if err != nil {
			return err
		}
		transfer := state.Transfers[request.Transfer.Certificate.Operation]
		for _, st := range transfer.Zones {
			if st.Zone.Collection != row.Collection || st.Zone.Location != row.Location || !st.Frozen || st.Transferred {
				continue
			}
			if !probed.CompareAndSwap(false, true) {
				continue
			}
			for i := range 100 {
				candidate := row
				candidate.ID = fmt.Sprintf("must-refuse-%d", i)
				if _, _, err := nodes[1].Store.Apply(candidate.ID, candidate); !errors.Is(err, storage.ErrFrozen) {
					return fmt.Errorf("old installed state bypassed current freeze: %v", err)
				}
			}
		}
		return nil
	}
	if err := nodes[2].Join(ctx); err != nil {
		t.Fatal(err)
	}
	if !probed.Load() {
		t.Fatal("fixture never reached the second frozen handoff")
	}
	var count int
	for _, node := range nodes {
		rows, err := node.Store.CausalInventory()
		if err != nil {
			t.Fatal(err)
		}
		for _, zone := range rows {
			count += len(zone.Records)
		}
	}
	if count != 1 {
		t.Fatalf("unexpected accepted rows: %d", count)
	}
}
