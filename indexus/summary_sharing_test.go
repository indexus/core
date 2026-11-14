package indexus

import (
	"context"
	"errors"
	"testing"
	"time"
)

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
