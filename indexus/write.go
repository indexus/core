package indexus

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"time"

	"github.com/indexus/go-indexus-core/internal/autoscale"
)

var ErrNodeFull = errors.New("node out of memory headroom")

var ErrJoining = errors.New("node still joining ownership")

// ErrInvalidKey marks a write the network can never accept as sent: a client
// error, not a retryable refusal.
var ErrInvalidKey = errors.New("invalid key")

func (n *Node) New(item *Item, root string, via Visited) error {
	if n.mesh == nil {
		return ErrNotReady
	}
	return n.meshWrite(item, root, false)
}

func (n *Node) Delete(item *Item, root string, via Visited) error {
	if n.mesh == nil {
		return ErrNotReady
	}
	return n.meshWrite(item, root, true)
}

func checkKey(item *Item, root string) error {
	if err := validKey(item, root); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidKey, err)
	}
	return nil
}

func validKey(item *Item, root string) error {
	switch {
	case item == nil:
		return errors.New("nil item")
	case item.Location == "":
		return errors.New("item without location")
	case root == "":
		return errors.New("empty root")
	case root != BASE64.Root() && !strings.HasPrefix(item.Location, root):
		return fmt.Errorf("root %q is not an ancestor of %q", root, item.Location)
	case len(item.Collection) > BASE64.IDLength(),
		len(item.Location) > BASE64.IDLength():
		return fmt.Errorf("key %s/%s is wider than an identifier", item.Collection, item.Location)
	}
	_, err := zoneKeyID(item.Collection, item.Location)
	return err
}

func (n *Node) GuardMemory(ctx context.Context) {
	limit := n.settings.memRefusePct
	if limit <= 0 {
		return
	}

	const every = time.Second

	for {
		used := autoscale.MemoryUsedPct()
		if used > 0 {

			if n.full.Load() {
				n.full.Store(used > limit-5)
			} else if used >= limit {
				slog.Warn("refusing writes, out of memory headroom",
					"mem_pct", used, "limit_pct", limit)
				n.full.Store(true)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
	}
}
