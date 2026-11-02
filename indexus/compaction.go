package indexus

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// CausalCompactionConfig enables conservative quiet pair folds. It never
// destroys a disk or stops a process; retired endpoints can still forward.
// Zero limits use bounded defaults. Automatic compaction is opt-in.
type CausalCompactionConfig struct {
	QuietFor, Interval, Timeout   time.Duration
	MaxMovedRows, MaxCombinedRows int
	MaxMovedBytes                 int64
}
type causalCompactionResult struct {
	At    time.Time
	Error string
}

func (c CausalCompactionConfig) limits() mesh.ColdConfig {
	return mesh.ColdConfig{MaxMovedRows: c.MaxMovedRows, MaxCombinedRows: c.MaxCombinedRows, MaxMovedBytes: c.MaxMovedBytes}
}
func (n *Node) EnableCausalCompaction(c CausalCompactionConfig) error {
	if n.mesh == nil {
		return fmt.Errorf("causal runtime required")
	}
	if c.QuietFor < 0 || c.Interval < 0 || c.Timeout < 0 || c.MaxMovedRows < 0 || c.MaxCombinedRows < 0 || c.MaxMovedBytes < 0 {
		return fmt.Errorf("invalid compaction bounds")
	}
	if c.QuietFor == 0 {
		c.QuietFor = 2 * time.Minute
	}
	if c.Interval == 0 {
		c.Interval = 5 * time.Second
	}
	if c.Timeout == 0 {
		c.Timeout = 90 * time.Second
	}
	n.mesh.lastWrite.Store(time.Now().UnixNano())
	n.mesh.compaction.Store(&c)
	return nil
}
func (n *Node) DisableCausalCompaction() {
	if n.mesh != nil {
		n.mesh.compaction.Store(nil)
	}
}

// CompactCausal is the explicit local entry point. It resumes durable work or
// starts one pair fold; it never directly edits routing membership or grants.
func (n *Node) CompactCausal(ctx context.Context, c CausalCompactionConfig) error {
	if n.mesh == nil {
		return fmt.Errorf("causal runtime required")
	}
	err := n.mesh.service.Compact(ctx, c.limits())
	refreshErr := n.meshRefreshView()
	if refreshErr != nil {
		return errors.Join(err, refreshErr)
	}
	if _, foldErr := n.meshFoldOnAuthorityChange(true); foldErr != nil {
		return errors.Join(err, foldErr)
	}
	return err
}
func (n *Node) meshScheduleCompaction() {
	if n.mesh == nil {
		return
	}
	c := n.mesh.compaction.Load()
	if c == nil {
		return
	}
	now := time.Now()
	if now.Sub(time.Unix(0, n.mesh.lastWrite.Load())) < c.QuietFor || now.Sub(time.Unix(0, n.mesh.lastColdAttempt.Load())) < c.Interval {
		return
	}
	snapshot, err := n.mesh.service.Store.CausalRouting()
	if err != nil {
		return
	}
	root, _ := snapshot.Identity()
	if root.Name == n.Name() || !snapshot.Current().HasName(n.Name()) {
		return
	}
	if !n.mesh.compactionRunning.CompareAndSwap(false, true) {
		return
	}
	n.mesh.lastColdAttempt.Store(now.UnixNano())
	go func() {
		defer n.mesh.compactionRunning.Store(false)
		ctx, cancel := context.WithTimeout(context.Background(), c.Timeout)
		defer cancel()
		err := n.CompactCausal(ctx, *c)
		result := &causalCompactionResult{At: time.Now()}
		if err != nil && !errors.Is(err, protocol.ErrNoBetterConfiguration) && !errors.Is(err, protocol.ErrColdPlanPreempted) {
			result.Error = err.Error()
		}
		n.mesh.lastColdResult.Store(result)
	}()
}
