package indexus_test

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	indexus "github.com/indexus/go-indexus-core/indexus"
)

func TestInsertWindowSum(t *testing.T) {
	w := indexus.NewInsertWindow(3 * time.Minute)
	w.Record(10)
	w.Record(5)
	if got := w.Sum(); got != 15 {
		t.Fatalf("sum=%d want 15", got)
	}
}

// Disabling a signal is explicit in the configuration, without environment overrides.
func TestExplicitlyDisabledDiskSignal(t *testing.T) {
	var ups atomic.Int64
	a := indexus.NewAutoscaleController(indexus.AutoscaleConfig{
		Enabled:           true,
		Role:              "bootstrap",
		DisableDiskSignal: true,
		Window:            time.Minute,
		Cooldown:          time.Hour,
		PressureHold:      time.Millisecond,
		MemLimitPct:       99,
		CPULimitPct:       99,
		MemRisePct:        1000,
		RiseHold:          time.Hour,
	})
	if got := a.Snapshot()["disk_min_free"]; got != float64(0) {
		t.Fatalf("disk_min_free=%v want 0", got)
	}
	hotDisk := indexus.PressureInput{
		SelfName:  "self",
		Resources: indexus.ResourceSample{DiskFreePct: 1, DiskOK: true, MemPct: 1},
	}
	for i := 0; i < 5; i++ {
		a.Tick(hotDisk, func(indexus.ScaleUpRequest) error { ups.Add(1); return nil }, nil)
		time.Sleep(5 * time.Millisecond)
	}
	if ups.Load() != 0 {
		t.Fatalf("disk=0 still triggered scale-up: ups=%d reason=%v", ups.Load(), a.Snapshot()["last_reason"])
	}
}

func TestInsertWindowShortExpires(t *testing.T) {
	// Buckets are 1s when the window is under 2 minutes, so a "short"
	// window cannot be smaller than one second.
	w := indexus.NewInsertWindow(time.Second)
	w.Record(7)
	if got := w.Sum(); got != 7 {
		t.Fatalf("sum=%d want 7", got)
	}
	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if w.Sum() == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("short window did not expire, sum=%d", w.Sum())
}

func pressure(queue int) indexus.PressureInput {
	return indexus.PressureInput{Queue: queue, SelfName: "selfNode000000000000000000000000"}
}

func memHot(pct float64) indexus.PressureInput {
	return indexus.PressureInput{
		SelfName:  "selfNode000000000000000000000000",
		Resources: indexus.ResourceSample{MemPct: pct, DiskFreePct: 80, DiskOK: true},
	}
}

func underPressure() indexus.AutoscaleConfig {
	return indexus.AutoscaleConfig{
		Enabled:        true,
		Role:           "bootstrap",
		Window:         time.Minute,
		Cooldown:       time.Hour,
		PressureHold:   time.Millisecond,
		MemLimitPct:    65,
		MemFloorPct:    20,
		MemRefusePct:   60,
		DiskMinFreePct: 1,
		CPULimitPct:    99,
		MemRisePct:     1000,
		CPURisePct:     1000,
		RiseHold:       time.Hour,
	}
}

func TestAutoscaleUpTriggersOnce(t *testing.T) {
	var ups atomic.Int64
	a := indexus.NewAutoscaleController(underPressure())

	up := func(req indexus.ScaleUpRequest) error { ups.Add(1); return nil }
	a.Tick(memHot(80), up, nil)
	time.Sleep(50 * time.Millisecond)
	a.Tick(memHot(80), up, nil)
	time.Sleep(50 * time.Millisecond)

	if got := ups.Load(); got != 1 {
		t.Fatalf("ups=%d want 1", got)
	}
}

func TestAutoscaleIgnoresWriteVolumeWithoutBacklog(t *testing.T) {
	var ups atomic.Int64
	a := indexus.NewAutoscaleController(underPressure())

	for i := 0; i < 500_000; i++ {
		a.RecordInsert()
	}
	for i := 0; i < 5; i++ {
		a.Tick(pressure(0), func(indexus.ScaleUpRequest) error { ups.Add(1); return nil }, nil)
		time.Sleep(5 * time.Millisecond)
	}

	if got := ups.Load(); got != 0 {
		t.Fatalf("a node keeping up with its writes asked for %d nodes", got)
	}
}

func TestAutoscaleIgnoresQueueBacklog(t *testing.T) {
	var ups atomic.Int64
	cfg := underPressure()
	cfg.QueueAbsThreshold = 10
	a := indexus.NewAutoscaleController(cfg)

	up := func(indexus.ScaleUpRequest) error { ups.Add(1); return nil }
	a.Tick(pressure(0), up, nil)
	a.Tick(pressure(5000), up, nil)
	time.Sleep(20 * time.Millisecond)
	a.Tick(pressure(5000), up, nil)
	time.Sleep(50 * time.Millisecond)

	if got := ups.Load(); got != 0 {
		t.Fatalf("scaled on a queue alone: ups=%d", got)
	}
}

func TestAutoscaleWaitsForTheSignalToLast(t *testing.T) {
	var ups atomic.Int64
	cfg := underPressure()
	cfg.PressureHold = time.Hour
	cfg.MemLimitPct = 90
	a := indexus.NewAutoscaleController(cfg)

	up := func(indexus.ScaleUpRequest) error { ups.Add(1); return nil }

	a.Tick(memHot(50), up, nil)
	time.Sleep(20 * time.Millisecond)
	a.Tick(memHot(55), up, nil)
	time.Sleep(50 * time.Millisecond)

	if got := ups.Load(); got != 0 {
		t.Fatalf("scaled on a signal younger than the hold: ups=%d", got)
	}
}

func TestAutoscaleReportsMemoryReason(t *testing.T) {
	reason := make(chan string, 4)
	a := indexus.NewAutoscaleController(underPressure())

	a.Tick(memHot(80), func(req indexus.ScaleUpRequest) error { reason <- req.Reason; return nil }, nil)
	time.Sleep(20 * time.Millisecond)

	select {
	case got := <-reason:
		if got != "mem" {
			t.Fatalf("reason=%q want mem", got)
		}
	case <-time.After(time.Second):
		t.Fatal("a node past its memory limit never asked for a node")
	}
}

func TestAutoscaleAllowsScaleUpWhileTransferBusy(t *testing.T) {
	var ups atomic.Int64
	a := indexus.NewAutoscaleController(underPressure())
	a.SetNearBuilder(func(reason string, spawnN int, fallback string) []string {
		return []string{"splitNearKey0000000"}
	})

	busy := memHot(80)
	busy.SelfName = "selfName0000000000"
	var gotNear atomic.Value
	a.Tick(busy, func(req indexus.ScaleUpRequest) error {
		ups.Add(1)
		gotNear.Store(req.PreferNear)
		return nil
	}, nil)
	time.Sleep(30 * time.Millisecond)
	if ups.Load() != 1 {
		t.Fatalf("ups=%d want 1 while transfer busy (split placement)", ups.Load())
	}
	near, _ := gotNear.Load().(string)
	if near != "splitNearKey0000000" {
		t.Fatalf("prefer_near=%q want load-split builder result", near)
	}
}

func TestAutoscalePreferNearUsesLoadSplitNotHeat(t *testing.T) {
	a := indexus.NewAutoscaleController(underPressure())
	// Heat inserts must not drive PreferNear.
	for i := 0; i < 50; i++ {
		a.RecordInsertAt("col", "AAAA...")
	}
	a.SetNearBuilder(func(reason string, spawnN int, fallback string) []string {
		return []string{"dichotomyKey000000"}
	})
	var request atomic.Value
	a.Tick(memHot(80), func(req indexus.ScaleUpRequest) error {
		request.Store(req)
		return nil
	}, nil)
	time.Sleep(30 * time.Millisecond)
	got, _ := request.Load().(indexus.ScaleUpRequest)
	if got.PreferNear != "dichotomyKey000000" {
		t.Fatalf("prefer_near=%q want dichotomy split, not hot prefix", got.PreferNear)
	}
	if len(got.PreferNears) != 1 || got.PreferNears[0] != "dichotomyKey000000" {
		t.Fatalf("prefer_nears=%v", got.PreferNears)
	}
}

func TestAutoscaleUpSkipsFailed(t *testing.T) {
	cfg := underPressure()
	cfg.Cooldown = time.Millisecond
	a := indexus.NewAutoscaleController(cfg)

	a.Tick(memHot(80), func(indexus.ScaleUpRequest) error {
		return fmt.Errorf("issuer refused")
	}, nil)
	time.Sleep(50 * time.Millisecond)
	if snap := a.Snapshot(); snap["scale_ups_done"].(int) != 0 {
		t.Fatalf("scale_ups_done=%v want 0 after failure", snap["scale_ups_done"])
	}

	a.Tick(memHot(80), func(indexus.ScaleUpRequest) error { return nil }, nil)
	time.Sleep(50 * time.Millisecond)
	if snap := a.Snapshot(); snap["scale_ups_done"].(int) != 1 {
		t.Fatalf("scale_ups_done=%v want 1 after success", snap["scale_ups_done"])
	}
}

func TestAutoscaleSpawnedCanScaleUp(t *testing.T) {
	var ups atomic.Int64
	cfg := underPressure()
	cfg.Role = "spawned"
	cfg.DownThreshold = 1
	cfg.DownHold = time.Hour
	a := indexus.NewAutoscaleController(cfg)

	up := func(indexus.ScaleUpRequest) error { ups.Add(1); return nil }
	down := func() error { t.Error("should not downscale while scaling up"); return nil }
	a.Tick(memHot(80), up, down)
	time.Sleep(50 * time.Millisecond)

	if ups.Load() != 1 {
		t.Fatalf("spawned ups=%d want 1", ups.Load())
	}
}

func TestAutoscaleCPUSaturationCounts(t *testing.T) {
	var ups atomic.Int64
	cfg := underPressure()
	cfg.CPULimitPct = 80
	a := indexus.NewAutoscaleController(cfg)

	hot := indexus.PressureInput{
		Queue:     0,
		SelfName:  "self",
		Resources: indexus.ResourceSample{CPUPct: 92, CPUOK: true, DiskFreePct: 80, DiskOK: true},
	}
	up := func(req indexus.ScaleUpRequest) error {
		if req.Reason != "cpu" {
			t.Errorf("reason=%q want cpu", req.Reason)
		}
		ups.Add(1)
		return nil
	}
	a.Tick(hot, up, nil)
	time.Sleep(20 * time.Millisecond)
	a.Tick(hot, up, nil)
	time.Sleep(50 * time.Millisecond)

	if ups.Load() != 1 {
		t.Fatalf("ups=%d want 1 on sustained cpu saturation", ups.Load())
	}
}

func TestAutoscaleIgnoresMissingCPUReading(t *testing.T) {
	var ups atomic.Int64
	a := indexus.NewAutoscaleController(underPressure())

	blind := indexus.PressureInput{
		Queue:     0,
		SelfName:  "self",
		Resources: indexus.ResourceSample{CPUPct: 0, CPUOK: false, DiskFreePct: 80, DiskOK: true},
	}
	for i := 0; i < 4; i++ {
		a.Tick(blind, func(indexus.ScaleUpRequest) error { ups.Add(1); return nil }, nil)
		time.Sleep(10 * time.Millisecond)
	}

	if ups.Load() != 0 {
		t.Fatalf("scaled with no cpu reading at all: ups=%d", ups.Load())
	}
}

func TestAutoscaleAsksBeforeMemoryRunsOut(t *testing.T) {
	var reason atomic.Value
	cfg := underPressure()
	cfg.MemLimitPct = 85
	cfg.MemLead = 3 * time.Minute
	cfg.MemFloorPct = 50
	cfg.MemRefusePct = 95
	a := indexus.NewAutoscaleController(cfg)

	up := func(req indexus.ScaleUpRequest) error { reason.Store(req.Reason); return nil }

	for i, pct := range []float64{60, 63, 66} {
		a.Tick(indexus.PressureInput{
			Queue:     0,
			SelfName:  "self",
			Resources: indexus.ResourceSample{MemPct: pct, DiskFreePct: 80, DiskOK: true},
		}, up, nil)
		if i == 0 && reason.Load() != nil {
			t.Fatal("asked on the very first memory reading, with no trend to go on")
		}
		time.Sleep(30 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)

	if got := reason.Load(); got != "mem_filling" {
		t.Fatalf("reason=%v want mem_filling well before the limit", got)
	}
}

func TestAutoscaleIgnoresFlatMemory(t *testing.T) {
	var ups atomic.Int64
	cfg := underPressure()
	cfg.MemLimitPct = 85
	cfg.MemRefusePct = 95
	a := indexus.NewAutoscaleController(cfg)

	flat := indexus.PressureInput{
		Queue:     0,
		SelfName:  "self",
		Resources: indexus.ResourceSample{MemPct: 60, DiskFreePct: 80, DiskOK: true},
	}
	for i := 0; i < 5; i++ {
		a.Tick(flat, func(indexus.ScaleUpRequest) error { ups.Add(1); return nil }, nil)
		time.Sleep(10 * time.Millisecond)
	}

	if ups.Load() != 0 {
		t.Fatalf("scaled on memory that never moved: ups=%d", ups.Load())
	}
}

func TestAutoscaleIgnoresAColdStartRamp(t *testing.T) {
	var ups atomic.Int64
	cfg := underPressure()
	cfg.MemLimitPct = 85
	cfg.MemFloorPct = 50
	cfg.MemRefusePct = 95
	a := indexus.NewAutoscaleController(cfg)

	for _, pct := range []float64{2, 9, 17, 24} {
		a.Tick(indexus.PressureInput{
			Queue:     0,
			SelfName:  "self",
			Resources: indexus.ResourceSample{MemPct: pct, DiskFreePct: 80, DiskOK: true},
		}, func(indexus.ScaleUpRequest) error { ups.Add(1); return nil }, nil)
		time.Sleep(20 * time.Millisecond)
	}

	if ups.Load() != 0 {
		t.Fatalf("a node booting into half an empty host asked for help: ups=%d", ups.Load())
	}
}

func TestAutoscaleHardMemTriggers(t *testing.T) {
	var ups atomic.Int64
	cfg := underPressure()
	cfg.MemLimitPct = 50
	a := indexus.NewAutoscaleController(cfg)

	in := indexus.PressureInput{
		Queue:    0,
		SelfName: "self",
		Resources: indexus.ResourceSample{
			MemPct:      90,
			DiskFreePct: 80,
			DiskOK:      true,
		},
	}
	a.Tick(in, func(req indexus.ScaleUpRequest) error {
		if req.Reason != "mem" {
			t.Errorf("reason=%q want mem", req.Reason)
		}
		ups.Add(1)
		return nil
	}, nil)
	time.Sleep(50 * time.Millisecond)

	if ups.Load() != 1 {
		t.Fatalf("ups=%d want 1 on hard mem", ups.Load())
	}
}

func TestAutoscaleDownNeedsHold(t *testing.T) {
	var downs atomic.Int64
	a := indexus.NewAutoscaleController(indexus.AutoscaleConfig{
		Enabled:           true,
		Role:              "spawned",
		DownThreshold:     5,
		DownHold:          80 * time.Millisecond,
		Window:            time.Minute,
		Cooldown:          0,
		QueueAbsThreshold: 10000,
		MemLimitPct:       99,
		DiskMinFreePct:    1,
	})
	for i := 0; i < 6; i++ {
		a.RecordInsert()
	}
	a.Tick(pressure(0), nil, func() error { downs.Add(1); return nil })
	if downs.Load() != 0 {
		t.Fatal("should not downscale while still hot")
	}
	a = indexus.NewAutoscaleController(indexus.AutoscaleConfig{
		Enabled:           true,
		Role:              "spawned",
		DownThreshold:     5,
		DownHold:          80 * time.Millisecond,
		Window:            2 * time.Second,
		Cooldown:          0,
		QueueAbsThreshold: 10000,
		MemLimitPct:       99,
		DiskMinFreePct:    1,
	})
	for i := 0; i < 6; i++ {
		a.RecordInsert()
	}
	a.Tick(pressure(0), nil, nil)
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if a.Snapshot()["inserts_window"].(int64) == 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	a.Tick(pressure(0), nil, func() error { downs.Add(1); return nil })
	if downs.Load() != 0 {
		t.Fatal("should not downscale immediately on first quiet tick")
	}
	time.Sleep(200 * time.Millisecond)
	a.Tick(pressure(0), nil, func() error { downs.Add(1); return nil })
	time.Sleep(50 * time.Millisecond)
	if got := downs.Load(); got != 1 {
		t.Fatalf("downs=%d want 1", got)
	}
}

func TestAutoscaleDownSkipsVirgin(t *testing.T) {
	var downs atomic.Int64
	a := indexus.NewAutoscaleController(indexus.AutoscaleConfig{
		Enabled:           true,
		Role:              "spawned",
		DownThreshold:     5,
		DownHold:          time.Millisecond,
		Window:            time.Minute,
		Cooldown:          0,
		QueueAbsThreshold: 10000,
		MemLimitPct:       99,
		DiskMinFreePct:    1,
	})
	for i := 0; i < 20; i++ {
		a.Tick(pressure(0), nil, func() error { downs.Add(1); return nil })
		time.Sleep(5 * time.Millisecond)
	}
	if downs.Load() != 0 {
		t.Fatalf("virgin spawned SoftLeft: downs=%d", downs.Load())
	}
}

func TestAutoscaleDownWithPendingQueue(t *testing.T) {
	var downs atomic.Int64
	a := indexus.NewAutoscaleController(indexus.AutoscaleConfig{
		Enabled:           true,
		Role:              "spawned",
		DownThreshold:     5,
		DownHold:          50 * time.Millisecond,
		Window:            2 * time.Second,
		Cooldown:          0,
		QueueAbsThreshold: 100000,
		MemLimitPct:       99,
		DiskMinFreePct:    1,
	})
	for i := 0; i < 6; i++ {
		a.RecordInsert()
	}
	a.Tick(pressure(0), nil, nil)
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if a.Snapshot()["inserts_window"].(int64) == 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	a.Tick(pressure(5000), nil, func() error { downs.Add(1); return nil })
	time.Sleep(200 * time.Millisecond)
	a.Tick(pressure(5000), nil, func() error { downs.Add(1); return nil })
	time.Sleep(50 * time.Millisecond)
	if got := downs.Load(); got != 1 {
		t.Fatalf("downs=%d want 1 with non-empty queue", got)
	}
}

func TestAutoscaleRapidMemRiseAsksForNode(t *testing.T) {
	var reason atomic.Value
	cfg := underPressure()
	cfg.MemLimitPct = 90
	cfg.MemFloorPct = 80
	cfg.MemRisePct = 1
	cfg.RiseHold = time.Millisecond
	a := indexus.NewAutoscaleController(cfg)

	up := func(req indexus.ScaleUpRequest) error { reason.Store(req.Reason); return nil }

	for i, pct := range []float64{2, 7, 12} {
		a.Tick(indexus.PressureInput{
			SelfName:  "self",
			Resources: indexus.ResourceSample{MemPct: pct, DiskFreePct: 80, DiskOK: true},
		}, up, nil)
		if i == 0 && reason.Load() != nil {
			t.Fatal("asked on the first sample, with no rise rate yet")
		}
		time.Sleep(40 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)

	if got := reason.Load(); got != "mem_rise" {
		t.Fatalf("reason=%v want mem_rise", got)
	}
}

func TestAutoscaleFlatLowMemDoesNotRise(t *testing.T) {
	var ups atomic.Int64
	cfg := underPressure()
	cfg.MemLimitPct = 90
	cfg.MemRisePct = 1
	cfg.RiseHold = time.Millisecond
	a := indexus.NewAutoscaleController(cfg)

	flat := indexus.PressureInput{
		SelfName:  "self",
		Resources: indexus.ResourceSample{MemPct: 8, DiskFreePct: 80, DiskOK: true},
	}
	for i := 0; i < 6; i++ {
		a.Tick(flat, func(indexus.ScaleUpRequest) error { ups.Add(1); return nil }, nil)
		time.Sleep(20 * time.Millisecond)
	}

	if ups.Load() != 0 {
		t.Fatalf("scaled on flat low memory: ups=%d", ups.Load())
	}
}

func TestAutoscaleCPURiseBelowFloorIgnored(t *testing.T) {
	var ups atomic.Int64
	cfg := underPressure()
	cfg.CPULimitPct = 90
	cfg.CPUFloorPct = 20
	cfg.CPURisePct = 1
	cfg.RiseHold = time.Millisecond
	cfg.MemRisePct = 1000
	a := indexus.NewAutoscaleController(cfg)

	up := func(indexus.ScaleUpRequest) error { ups.Add(1); return nil }
	for i, pct := range []float64{2, 8, 14} {
		a.Tick(indexus.PressureInput{
			SelfName: "self",
			Resources: indexus.ResourceSample{
				CPUPct: pct, CPUOK: true, MemPct: 5, DiskFreePct: 80, DiskOK: true,
			},
		}, up, nil)
		if i == 0 && ups.Load() != 0 {
			t.Fatal("asked on first CPU sample")
		}
		time.Sleep(40 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	if ups.Load() != 0 {
		t.Fatalf("cpu_rise below floor spawned: ups=%d", ups.Load())
	}
}

func TestAutoscaleRapidMemRiseAsksSpawnCountOne(t *testing.T) {
	var gotCount atomic.Int64
	var reason atomic.Value
	cfg := underPressure()
	cfg.MemLimitPct = 90
	cfg.MemFloorPct = 80
	cfg.MemRisePct = 1
	cfg.RiseHold = time.Millisecond
	cfg.MemRefusePct = 68
	a := indexus.NewAutoscaleController(cfg)

	up := func(req indexus.ScaleUpRequest) error {
		reason.Store(req.Reason)
		gotCount.Store(int64(req.SpawnCount))
		return nil
	}
	for i, pct := range []float64{2, 7, 12} {
		a.Tick(indexus.PressureInput{
			SelfName:  "self",
			Resources: indexus.ResourceSample{MemPct: pct, DiskFreePct: 80, DiskOK: true},
		}, up, nil)
		if i == 0 && reason.Load() != nil {
			t.Fatal("asked on the first sample")
		}
		time.Sleep(40 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	if reason.Load() != "mem_rise" {
		t.Fatalf("reason=%v want mem_rise", reason.Load())
	}
	if gotCount.Load() != 1 {
		t.Fatalf("spawn_count=%d want 1", gotCount.Load())
	}
}

func TestAutoscaleHardMemSpawnCount(t *testing.T) {
	cfg := underPressure()
	cfg.MemLimitPct = 55
	cfg.MemRefusePct = 68
	a := indexus.NewAutoscaleController(cfg)

	var reason atomic.Value
	var count atomic.Int64
	up := func(req indexus.ScaleUpRequest) error {
		reason.Store(req.Reason)
		count.Store(int64(req.SpawnCount))
		return nil
	}
	// Below refuse: soft path only (mem_filling with hold), not instant mem.
	for _, pct := range []float64{56, 56, 56} {
		a.Tick(memHot(pct), up, nil)
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(40 * time.Millisecond)
	if reason.Load() != "mem_filling" {
		t.Fatalf("below refuse reason=%v want mem_filling", reason.Load())
	}
	if count.Load() != 1 {
		t.Fatalf("soft mem spawn_count=%d want 1", count.Load())
	}

	a = indexus.NewAutoscaleController(cfg)
	reason = atomic.Value{}
	count.Store(0)
	// At/above refuse: instant emergency "mem".
	a.Tick(memHot(70), up, nil)
	time.Sleep(50 * time.Millisecond)
	if reason.Load() != "mem" {
		t.Fatalf("at refuse reason=%v want mem", reason.Load())
	}
	if count.Load() != 1 {
		t.Fatalf("emergency mem spawn_count=%d want 1", count.Load())
	}
}

func TestAutoscaleMemFillingSpawnCountOne(t *testing.T) {
	cfg := underPressure()
	cfg.MemLimitPct = 55
	cfg.MemFloorPct = 20
	cfg.MemLead = time.Minute
	cfg.PressureHold = time.Millisecond
	cfg.MemRisePct = 1000
	cfg.MemRefusePct = 68
	a := indexus.NewAutoscaleController(cfg)

	var reason atomic.Value
	var count atomic.Int64
	up := func(req indexus.ScaleUpRequest) error {
		reason.Store(req.Reason)
		count.Store(int64(req.SpawnCount))
		return nil
	}

	for _, pct := range []float64{30, 31, 32} {
		a.Tick(indexus.PressureInput{
			SelfName:  "self",
			Resources: indexus.ResourceSample{MemPct: pct, DiskFreePct: 80, DiskOK: true},
		}, up, nil)
		time.Sleep(30 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	if reason.Load() != "mem_filling" {
		t.Fatalf("reason=%v want mem_filling", reason.Load())
	}
	if count.Load() != 1 {
		t.Fatalf("spawn_count=%d want 1 for mem_filling", count.Load())
	}
}

func TestAutoscaleAdmissionIndependentOfProvisioning(t *testing.T) {
	cfg := underPressure()
	cfg.Cooldown = time.Hour
	a := indexus.NewAutoscaleController(cfg)

	release := make(chan struct{})
	started := make(chan struct{})
	a.Tick(memHot(80), func(indexus.ScaleUpRequest) error {
		close(started)
		<-release
		return nil
	}, nil)

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("scale-up never started")
	}
	// Memory has recovered while the provisioner is still in flight.
	a.Tick(pressure(0), nil, nil)
	if a.ClientWritesBlocked() {
		t.Fatal("provisioner blocks healthy admission")
	}
	close(release)
	time.Sleep(50 * time.Millisecond)

	if a.ClientWritesBlocked() {
		t.Fatal("cooldown blocks healthy admission")
	}
}

func TestAutoscaleAsksForOneNodePerDecision(t *testing.T) {
	var ups atomic.Int64
	a := indexus.NewAutoscaleController(indexus.AutoscaleConfig{
		Enabled:        true,
		Role:           "bootstrap",
		Window:         time.Minute,
		Cooldown:       time.Hour,
		PressureHold:   time.Millisecond,
		MemLimitPct:    65,
		DiskMinFreePct: 1,
	})

	up := func(indexus.ScaleUpRequest) error { ups.Add(1); return nil }
	hot := indexus.PressureInput{
		SelfName:  "self",
		Resources: indexus.ResourceSample{MemPct: 80, DiskFreePct: 80, DiskOK: true},
	}
	for i := 0; i < 5; i++ {
		a.Tick(hot, up, nil)
		time.Sleep(20 * time.Millisecond)
	}

	if n := ups.Load(); n != 1 {
		t.Fatalf("scale requests=%d want 1 while the cooldown holds", n)
	}
	if snap := a.Snapshot(); snap["scale_ups_done"].(int) != 1 {
		t.Fatalf("scale_ups_done=%v want 1", snap["scale_ups_done"])
	}
}
