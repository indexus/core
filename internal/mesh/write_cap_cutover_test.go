package mesh

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// CAP-2 through a cutover: a write that meets a frozen zone, waits for the
// cutover and is applied by the local retry costs this vnode exactly one
// token. Before, the token was given back on ErrFrozen and the retry applied
// the write for free.
func TestCAP2_LocalRetryAfterAbortedCutoverSpendsOneToken(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, nodes := meshFixture(t, 2)
	nodes[1].VNode.ID = tree.ID{0, 1}
	source := nodes[0]
	if _, err := source.Write(ctx, "w1", storage.Record{
		Collection: "0000000000000001", Location: "00", ID: "id1", Metrics: []float64{1},
	}); err != nil {
		t.Fatal(err)
	}
	state, err := source.Store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	auth, err := state.Authority()
	if err != nil {
		t.Fatal(err)
	}
	leaves, err := auth.Leaves(tree.Region{})
	if err != nil {
		t.Fatal(err)
	}
	grant, err := auth.Grant(leaves[0])
	if err != nil {
		t.Fatal(err)
	}
	const op = "handoff:cap2-cutover"
	if _, err := source.Store.BeginCausal(ctx, op, leaves[0], nodes[1].Self, grant.Region); err != nil {
		t.Fatal(err)
	}
	zones, err := source.Store.TransferZones(op)
	if err != nil || len(zones) == 0 {
		t.Fatalf("TransferZones: %v len=%d", err, len(zones))
	}
	zone := zones[0].Zone
	keys := []tree.ZoneKey{zone}
	done := source.beginCutover(keys)
	if _, err := source.Store.FreezeZones(op, keys); err != nil {
		t.Fatal(err)
	}
	record := storage.Record{Collection: zone.Collection, Location: zone.Location, ID: "during-cutover", Metrics: []float64{1}}
	if _, _, _, err := source.Store.ApplyRecordContext(ctx, "probe", record); !errors.Is(err, storage.ErrFrozen) {
		t.Fatalf("write to a frozen zone: %v, want ErrFrozen", err)
	}

	source.WriteRate = 1 // one token: the first take empties the bucket
	written := make(chan error, 1)
	go func() {
		out, err := source.Handle(ctx, Request{Kind: "write", RequestID: "cap2-cutover", Record: &record})
		if err == nil && out.AppliedBy != source.Self {
			err = errors.New("not applied by the source")
		}
		written <- err
	}()
	time.Sleep(50 * time.Millisecond) // the write is waiting in waitCutover
	if err := source.Store.AbortCausal(op); err != nil {
		t.Fatal(err)
	}
	source.endCutover(keys, done)
	if err := <-written; err != nil {
		t.Fatalf("write after the aborted cutover: %v", err)
	}
	source.writeCap.mu.Lock()
	tokens := source.writeCap.tokens
	source.writeCap.mu.Unlock()
	if tokens >= 1 {
		t.Fatalf("tokens=%v after one applied write with a rate of 1: the retry was not paid for", tokens)
	}
}
