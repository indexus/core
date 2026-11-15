package indexus

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/indexus/go-indexus-core/internal/tree"
)

// The controller requests process capacity. It does not grant write authority
// or block data admission while a provisioner is working. Node supplies the
// validated placement plan; the store remains the sole transactional writer.

type AutoscaleConfig struct {
	Enabled bool
	// ProvisionTimeout bounds control-plane calls independently of admission.
	ProvisionTimeout time.Duration

	Role           string
	ProvisionerURL string
	StoragePath    string

	Window   time.Duration
	Cooldown time.Duration

	PressureHold time.Duration

	MemLimitPct float64
	// DiskMinFreePct: free-disk floor that forces scale-up. 0 disables
	// (INDEXUS_DISK_MIN_FREE_PCT=0). Unset defaults to 35.
	DiskMinFreePct    float64
	DisableDiskSignal bool
	CPULimitPct       float64
	MemLead           time.Duration
	MemFloorPct       float64
	CPUFloorPct       float64
	MemRisePct        float64
	CPURisePct        float64
	RiseHold          time.Duration
	// MemRefusePct: emergency instant scale-up + same env as Settings write refuse
	// (INDEXUS_MEM_REFUSE_PCT). Soft mem scale uses MemLimitPct + hold instead.
	MemRefusePct float64
	// ItemsLimit: owned official item count that forces scale-up even without
	// mem/CPU pressure (0 disables). Env: INDEXUS_ITEMS_LIMIT.
	ItemsLimit int
	// ItemsOnly scales on ItemsLimit alone (plus the memory refusal guard):
	// experiments on shared hosts, where CPU, memory and disk readings belong
	// to the host rather than to one vnode.
	ItemsOnly bool
}

type InsertWindow struct {
	mu      sync.Mutex
	buckets []int64
	start   time.Time
	size    int
	bucket  time.Duration
}

func NewInsertWindow(window time.Duration) *InsertWindow {
	bucket := time.Minute
	if window > 0 && window < 2*time.Minute {
		bucket = time.Second
	}
	if window < bucket {
		window = bucket
	}
	n := int(window / bucket)
	if n < 1 {
		n = 1
	}
	if n > 120 {
		n = 120
	}
	return &InsertWindow{
		buckets: make([]int64, n),
		start:   time.Now().UTC().Truncate(bucket),
		size:    n,
		bucket:  bucket,
	}
}

func (w *InsertWindow) Record(n int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.rotateLocked()
	w.buckets[w.size-1] += n
}

func (w *InsertWindow) Sum() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.rotateLocked()
	var s int64
	for _, v := range w.buckets {
		s += v
	}
	return s
}

func (w *InsertWindow) rotateLocked() {
	now := time.Now().UTC().Truncate(w.bucket)
	elapsed := int(now.Sub(w.start) / w.bucket)
	if elapsed <= 0 {
		return
	}
	if elapsed >= w.size {
		for i := range w.buckets {
			w.buckets[i] = 0
		}
		w.start = now
		return
	}
	copy(w.buckets, w.buckets[elapsed:])
	for i := w.size - elapsed; i < w.size; i++ {
		w.buckets[i] = 0
	}
	w.start = w.start.Add(time.Duration(elapsed) * w.bucket)
}

type ScaleUpRequest struct {
	PreferNear string

	PreferNears []string
	Reason      string

	SpawnCount int
}

type PressureInput struct {
	Queue      int
	OwnedZones int
	OwnedItems int
	Resources  ResourceSample
	SelfName   string
	// Active lists the vnode ids of the current view, so a scale-up in flight
	// is known to have landed once a vnode near its target appears (SCALE-1).
	ActiveIDs []ID
}

// scaleUpLandingBits is how close an active vnode must be to a scale-up
// target to count as that scale-up having landed; spawned names keep 64 bits
// of their target (SPAWN-1).
const scaleUpLandingBits = 64

// scaleUpPatience bounds how long a vnode waits for its previous scale-up to
// land before asking again: a saturated donor makes the join slow.
const scaleUpPatience = 3 * time.Minute

type AutoscaleController struct {
	cfg AutoscaleConfig

	window *InsertWindow

	mu           sync.Mutex
	lastUpAt     time.Time
	upInFlight   atomic.Bool
	scaleUpsDone int

	lastQueue      int
	lastQueueAt    time.Time
	lastMem        float64
	lastMemAt      time.Time
	lastCPU        float64
	lastCPUAt      time.Time
	queueHotSince  time.Time
	riseHotSince   time.Time
	risingFast     bool
	lastReason     string
	lastPreferNear string
	// pending is the target of the last scale-up request, sent or timed out,
	// until a vnode near it is active (SCALE-1).
	pending      ID
	pendingSince time.Time
	lastPressure map[string]any

	// nearBuilder partitions retained owned load into PreferNear tags (~1/N each).
	nearBuilder func(reason string, spawnN int, fallback string) []string
}

func NewAutoscaleController(cfg AutoscaleConfig) *AutoscaleController {
	if cfg.ProvisionTimeout <= 0 {
		cfg.ProvisionTimeout = 15 * time.Second
	}
	if cfg.Window <= 0 {
		cfg.Window = time.Minute
	}
	if cfg.Cooldown <= 0 {
		cfg.Cooldown = 15 * time.Second
	}
	if cfg.Role == "" {
		cfg.Role = "bootstrap"
	}
	if cfg.PressureHold <= 0 {

		cfg.PressureHold = 30 * time.Second
	}

	if cfg.MemLimitPct <= 0 {
		cfg.MemLimitPct = 40
	}

	if cfg.DiskMinFreePct <= 0 && !cfg.DisableDiskSignal {
		cfg.DiskMinFreePct = 35
	}
	if cfg.CPULimitPct <= 0 {
		cfg.CPULimitPct = 70
	}
	if cfg.MemLead <= 0 {
		cfg.MemLead = 90 * time.Second
	}
	if cfg.MemFloorPct <= 0 {
		cfg.MemFloorPct = 25
	}
	if cfg.CPUFloorPct <= 0 {
		cfg.CPUFloorPct = 25
	}

	if cfg.MemRisePct <= 0 {
		cfg.MemRisePct = 2.0
	}
	if cfg.CPURisePct <= 0 {
		cfg.CPURisePct = 2.0
	}
	if cfg.RiseHold <= 0 {
		cfg.RiseHold = 12 * time.Second
	}

	if cfg.MemRefusePct <= 0 {
		cfg.MemRefusePct = 60
	}
	return &AutoscaleController{
		cfg:          cfg,
		window:       NewInsertWindow(cfg.Window),
		lastPressure: map[string]any{},
	}
}

func (a *AutoscaleController) RecordInsert() {
	a.RecordInsertAt("", "")
}

// RecordInsertAt counts an insert in the pressure window. Location is ignored
// for placement — PreferNear comes from weighted zone split only.
func (a *AutoscaleController) RecordInsertAt(collection, location string) {
	if a == nil || !a.cfg.Enabled {
		return
	}
	_ = collection
	_ = location
	a.window.Record(1)
}

func (a *AutoscaleController) Snapshot() map[string]any {
	if a == nil {
		return map[string]any{"enabled": false}
	}
	sum := a.window.Sum()
	a.mu.Lock()
	defer a.mu.Unlock()
	out := map[string]any{
		"enabled":          a.cfg.Enabled,
		"role":             a.cfg.Role,
		"inserts_window":   sum,
		"window":           a.cfg.Window.String(),
		"cooldown":         a.cfg.Cooldown.String(),
		"scale_ups_done":   a.scaleUpsDone,
		"up_in_flight":     a.upInFlight.Load(),
		"last_up_at":       a.lastUpAt,
		"pressure_hold":    a.cfg.PressureHold.String(),
		"mem_limit_pct":    a.cfg.MemLimitPct,
		"mem_floor_pct":    a.cfg.MemFloorPct,
		"cpu_floor_pct":    a.cfg.CPUFloorPct,
		"disk_min_free":    a.cfg.DiskMinFreePct,
		"cpu_limit_pct":    a.cfg.CPULimitPct,
		"mem_lead":         a.cfg.MemLead.String(),
		"mem_rise_pct":     a.cfg.MemRisePct,
		"cpu_rise_pct":     a.cfg.CPURisePct,
		"rise_hold":        a.cfg.RiseHold.String(),
		"mem_refuse_pct":   a.cfg.MemRefusePct,
		"items_limit":      a.cfg.ItemsLimit,
		"rising_fast":      a.risingFast,
		"admit_blocked":    a.clientWritesBlockedLocked(),
		"last_reason":      a.lastReason,
		"last_prefer_near": a.lastPreferNear,
		"pressure":         a.lastPressure,
	}
	return out
}

func (a *AutoscaleController) SetNearBuilder(fn func(reason string, spawnN int, fallback string) []string) {
	if a == nil {
		return
	}
	a.nearBuilder = fn
}

func (a *AutoscaleController) buildPreferNears(reason string, spawnN int, fallback string) []string {
	if a != nil && a.nearBuilder != nil {
		// Empty means "no stable placement" (e.g. no exclusive load) — do not
		// invent a PreferNear that would collide with the local mesh.
		return a.nearBuilder(reason, spawnN, fallback)
	}
	nears, _ := BASE64.PreferNearTargets(fallback, spawnN)
	return nears
}

func (a *AutoscaleController) evaluatePressure(in PressureInput) (fire bool, reason string) {
	sum := a.window.Sum()
	res := in.Resources
	now := time.Now()

	a.mu.Lock()
	queueDelta := in.Queue - a.lastQueue
	if a.lastQueueAt.IsZero() {
		queueDelta = 0
	}
	a.lastQueue = in.Queue
	a.lastQueueAt = now

	memRise := a.memRiseRateLocked(res.MemPct, now)
	cpuRise := a.cpuRiseRateLocked(res.CPUPct, res.CPUOK, now)
	projected := a.projectMemoryLocked(res.MemPct, now)

	rise := ""
	switch {
	case a.cfg.MemRisePct > 0 && memRise >= a.cfg.MemRisePct:
		rise = "mem_rise"
	case a.cfg.CPURisePct > 0 && res.CPUOK && res.CPUPct >= a.cfg.CPUFloorPct && cpuRise >= a.cfg.CPURisePct:
		rise = "cpu_rise"
	}

	level := ""
	switch {
	case a.cfg.MemLimitPct > 0 && res.MemPct >= a.cfg.MemFloorPct && projected >= a.cfg.MemLimitPct:
		level = "mem_filling"
	case a.cfg.CPULimitPct > 0 && res.CPUOK && res.CPUPct >= a.cfg.CPUFloorPct && res.CPUPct >= a.cfg.CPULimitPct:
		level = "cpu"
	}

	sustained := level
	if rise != "" {
		sustained = rise
	}
	a.risingFast = rise != ""

	holdNeed := a.cfg.PressureHold
	var held time.Duration
	if rise != "" {
		holdNeed = a.cfg.RiseHold
		a.queueHotSince = time.Time{}
		if a.riseHotSince.IsZero() {
			a.riseHotSince = now
		}
		held = now.Sub(a.riseHotSince)
	} else {
		a.riseHotSince = time.Time{}
		if level == "" {
			a.queueHotSince = time.Time{}
		} else if a.queueHotSince.IsZero() {
			a.queueHotSince = now
		}
		if !a.queueHotSince.IsZero() {
			held = now.Sub(a.queueHotSince)
		}
	}

	a.lastPressure = map[string]any{
		"queue":          in.Queue,
		"queue_delta":    queueDelta,
		"hot_signal":     sustained,
		"hot_for":        held.Round(time.Second).String(),
		"inserts_window": sum,
		"owned_items":    in.OwnedItems,
		"cpu_pct":        res.CPUPct,
		"cpu_rise":       cpuRise,
		"mem_pct":        res.MemPct,
		"mem_rise":       memRise,
		"mem_projected":  projected,
		"disk_free_pct":  res.DiskFreePct,
		"heap_inuse":     res.HeapInuse,
		"rss":            res.RSS,
	}
	a.mu.Unlock()

	if a.cfg.ItemsLimit > 0 && in.OwnedItems >= a.cfg.ItemsLimit {
		a.mu.Lock()
		a.lastPressure["hot_signal"] = "items"
		a.mu.Unlock()
		return true, "items"
	}
	if a.cfg.ItemsOnly {
		if a.cfg.MemRefusePct > 0 && res.MemPct >= a.cfg.MemRefusePct {
			return true, "mem"
		}
		return false, ""
	}
	// Emergency: at/above write-refuse threshold — spawn immediately (no hold).
	if a.cfg.MemRefusePct > 0 && res.MemPct >= a.cfg.MemRefusePct {
		return true, "mem"
	}
	if a.cfg.DiskMinFreePct > 0 && res.DiskOK && res.DiskFreePct < a.cfg.DiskMinFreePct {
		return true, "disk"
	}
	if sustained == "" || held < holdNeed {
		return false, ""
	}
	return true, sustained
}

// ClientWritesBlocked reports only measured memory exhaustion. Provisioning,
// cooldown and a rising-but-still-low signal are control-plane policy, not
// reasons to refuse an otherwise authorized durable write.
func (a *AutoscaleController) ClientWritesBlocked() bool {
	if a == nil || !a.cfg.Enabled {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.clientWritesBlockedLocked()
}
func (a *AutoscaleController) clientWritesBlockedLocked() bool {
	memory, _ := a.lastPressure["mem_pct"].(float64)
	return a.cfg.MemRefusePct > 0 && memory >= a.cfg.MemRefusePct
}

func (a *AutoscaleController) memRiseRateLocked(pct float64, now time.Time) float64 {
	previous, at := a.lastMem, a.lastMemAt
	if at.IsZero() || pct <= 0 {
		return 0
	}
	elapsed := now.Sub(at).Seconds()
	if elapsed <= 0 {
		return 0
	}
	rate := (pct - previous) / elapsed
	if rate < 0 {
		return 0
	}
	return rate
}

func (a *AutoscaleController) cpuRiseRateLocked(pct float64, ok bool, now time.Time) float64 {
	if !ok {
		a.lastCPU, a.lastCPUAt = 0, time.Time{}
		return 0
	}
	previous, at := a.lastCPU, a.lastCPUAt
	a.lastCPU, a.lastCPUAt = pct, now
	if at.IsZero() {
		return 0
	}
	elapsed := now.Sub(at).Seconds()
	if elapsed <= 0 {
		return 0
	}
	rate := (pct - previous) / elapsed
	if rate < 0 {
		return 0
	}
	return rate
}

func (a *AutoscaleController) projectMemoryLocked(pct float64, now time.Time) float64 {
	if pct <= 0 {
		return 0
	}
	previous, at := a.lastMem, a.lastMemAt
	a.lastMem, a.lastMemAt = pct, now
	if at.IsZero() {
		return pct
	}
	elapsed := now.Sub(at).Seconds()
	if elapsed <= 0 {
		return pct
	}
	slope := (pct - previous) / elapsed
	if slope <= 0 {
		return pct
	}
	return pct + slope*a.cfg.MemLead.Seconds()
}

// Tick requests capacity under pressure. There is no scale-down here: cool
// vnodes are folded by causal compaction (COLD-2), which is how a topology
// shrinks after a spike.
func (a *AutoscaleController) Tick(in PressureInput, scaleUp func(ScaleUpRequest) error) {
	if a == nil || !a.cfg.Enabled {
		return
	}
	now := time.Now()

	fire, reason := a.evaluatePressure(in)

	// SCALE-1: one scale-up in flight per vnode. A request that timed out may
	// still have started a node; asking again would send a second joiner to
	// the same saturated donor.
	a.mu.Lock()
	if !a.pendingSince.IsZero() {
		landed := false
		for _, id := range in.ActiveIDs {
			if int(tree.CommonPrefixLen(id, a.pending)) >= scaleUpLandingBits {
				landed = true
				break
			}
		}
		if landed || now.Sub(a.pendingSince) >= scaleUpPatience {
			a.pendingSince = time.Time{}
		} else {
			fire = false
		}
	}
	a.mu.Unlock()

	if !fire {
		a.mu.Lock()
		a.lastReason = ""
		a.mu.Unlock()
	}

	a.mu.Lock()
	inCooldown := !a.lastUpAt.IsZero() && now.Sub(a.lastUpAt) < a.cfg.Cooldown
	a.mu.Unlock()

	if fire && !inCooldown && !a.upInFlight.Load() {
		const spawnN = 1
		// Dichotomy over exclusive owned zones (~½ items), avoiding known peers.
		nears := a.buildPreferNears(reason, spawnN, in.SelfName)
		if len(nears) == 0 {
			slog.Info("scale-up skipped: no stable PreferNear (no exclusive load among known peers)",
				"reason", reason, "self", in.SelfName)
			return
		}
		preferNear := nears[0]
		req := ScaleUpRequest{PreferNear: preferNear, PreferNears: nears, Reason: reason, SpawnCount: len(nears)}
		a.mu.Lock()
		a.lastReason = reason
		a.lastPreferNear = preferNear
		if target, err := BASE64.Decode(preferNear); err == nil {
			a.pending, a.pendingSince = FromSlice(target), now
		}
		a.mu.Unlock()
		a.upInFlight.Store(true)
		go func() {
			defer a.upInFlight.Store(false)
			if scaleUp != nil {
				if err := scaleUp(req); err != nil {
					slog.Warn("scale-up failed", "reason", req.Reason, "spawn_count", req.SpawnCount, "err", err)
					if !maybeStarted(err) {
						// A definite refusal started nothing: ask again freely.
						a.mu.Lock()
						a.pendingSince = time.Time{}
						a.mu.Unlock()
					}
					return
				}
			}
			a.mu.Lock()
			a.lastUpAt = time.Now()
			a.scaleUpsDone++

			a.queueHotSince = time.Time{}
			a.riseHotSince = time.Time{}
			a.mu.Unlock()
		}()
	}

}

func (a *AutoscaleController) PostScale(provisionerURL, requesterID string, inserts int64, owned int, preferNear, reason string, spawnCount int, preferNears []string) error {
	if preferNear == "" {
		preferNear = requesterID
	}
	if reason == "" {
		reason = "resource_pressure"
	}
	if spawnCount < 1 {
		spawnCount = 1
	}
	if spawnCount > 3 {
		spawnCount = 3
	}
	if len(preferNears) == 0 {
		preferNears, _ = BASE64.PreferNearTargets(preferNear, spawnCount)
	}
	body, _ := json.Marshal(map[string]any{
		"requester_id":  requesterID,
		"local_inserts": inserts,
		"owned_zones":   owned,
		"reason":        reason,
		"role":          a.cfg.Role,
		"prefer_near":   preferNear,
		"prefer_nears":  preferNears,
		"spawn_count":   spawnCount,
	})
	ctx, cancel := context.WithTimeout(context.Background(), a.cfg.ProvisionTimeout)
	defer cancel()
	return postJSONContext(ctx, provisionerURL+"/v1/scale", body)
}

func postJSONContext(ctx context.Context, url string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if tok := os.Getenv("INDEXUS_BEARER"); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
	if err != nil {
		return fmt.Errorf("issuer response: %w", err)
	}
	if len(answer) > 1<<20 {
		return fmt.Errorf("issuer response exceeds 1 MiB")
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("status %d: %s", resp.StatusCode, string(answer))
	}
	slog.Debug("issuer answered", "url", url, "answer", string(answer))
	return nil
}

// Process spawn remains the machine provisioner. PreferNear tags come only
// from a validated HotTrie or Regional ADD plan. No plan means no spawn.

// EnableAutoscale wires the process-spawn controller. Placement tags are
// taken from a validated topology plan when HotTrie/Regional ADD applies.
func (n *Node) EnableAutoscale(cfg AutoscaleConfig) {
	n.autoscale = NewAutoscaleController(cfg)
	n.autoscale.SetNearBuilder(n.preferNearsForDemand)
}

func (n *Node) AutoscaleSnapshot() map[string]any {
	if n.autoscale == nil {
		return map[string]any{"enabled": false}
	}
	return n.autoscale.Snapshot()
}

// retainedOwnedMetrics reports the current stable ownership snapshot. Handoff
// rounds are synchronous under transferMu, so there is no pending-outbound set.
func (n *Node) retainedOwnedMetrics() (zones, items int) {
	_, zones = n.OwnershipStats()
	return zones, n.Items()
}

func (n *Node) AutoscaleTick() {
	if n.autoscale == nil {
		return
	}
	cfg := n.autoscale.cfg
	diskPath := cfg.StoragePath
	if diskPath == "" {
		diskPath = "."
	}
	zones, items := n.retainedOwnedMetrics()
	in := PressureInput{
		Queue:      0,
		OwnedZones: zones,
		OwnedItems: items,
		Resources:  SampleResources(diskPath),
		SelfName:   n.Name(),
	}
	if view := n.topologyView(); view != nil {
		for _, v := range view.Active {
			in.ActiveIDs = append(in.ActiveIDs, v.ID)
		}
	}
	n.autoscale.Tick(in,
		func(req ScaleUpRequest) error {
			inserts := n.autoscale.window.Sum()
			spawnN := req.SpawnCount
			if spawnN < 1 {
				spawnN = 1
			}
			slog.Info("under pressure, asking for peers",
				"reason", req.Reason,
				"spawn_count", spawnN,
				"prefer_near", req.PreferNear,
				"prefer_nears", req.PreferNears,
				"queue", in.Queue,
				"inserts_window", inserts,
				"owned_items_retained", in.OwnedItems,
				"cpu_pct", in.Resources.CPUPct,
				"mem_pct", in.Resources.MemPct,
				"disk_free_pct", in.Resources.DiskFreePct,
			)
			return n.autoscale.PostScale(
				cfg.ProvisionerURL, n.Name(), inserts, zones,
				req.PreferNear, req.Reason, spawnN, req.PreferNears,
			)
		},
	)
}

func SpawnTags(vp *ValidatedPlan, comps []*ActivationComponent, spawnN int) []string {
	if spawnN < 1 {
		spawnN = 1
	}
	var names []string
	seen := map[string]bool{}
	add := func(name string) {
		if name == "" || seen[name] {
			return
		}
		seen[name] = true
		names = append(names, name)
	}
	for _, c := range comps {
		for _, d := range c.Delta.Add {
			add(d.Name)
			if len(names) >= spawnN {
				return names
			}
		}
	}
	if vp != nil {
		for _, d := range vp.Plan.Add {
			add(d.Name)
			if len(names) >= spawnN {
				return names
			}
		}
	}
	return names
}

func zoneKeysFromStats(zones []ZoneStats) []tree.ZoneKey {
	out := make([]tree.ZoneKey, 0, len(zones))
	for _, z := range zones {
		out = append(out, z.Zone)
	}
	return out
}

// maybeStarted: a request that got no answer may still have started a node;
// an explicit refusal did not.
func maybeStarted(err error) bool {
	var timeout interface{ Timeout() bool }
	return errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &timeout) && timeout.Timeout())
}
