package benchmark

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/indexus/go-indexus-core/indexus"
	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/cluster"
	"github.com/indexus/go-indexus-core/internal/mesh"
)

type Event struct {
	Index                                            int
	Scheduled, Offered, Started, Finished, ServiceMS float64
	Attempts                                         int
	Status, Error                                    string
}

// Record IDs are scoped by collection and zone in the durable protocol.
// Observers must use the same identity without inventing global ID uniqueness.
type recordIdentity struct{ collection, location, id string }

func recordKey(r cluster.Record) recordIdentity {
	return recordIdentity{r.Collection, r.Location, r.ID}
}
func (k recordIdentity) String() string {
	return fmt.Sprintf("%q/%q/%q", k.collection, k.location, k.id)
}

type Sample struct {
	ViewVariants                                            int
	WriterViewVariants                                      int
	Seconds                                                 float64
	Scope, Node, VNode, Phase                               string
	Machines                                                int
	Scheduled, ACK, Rejected, Transient, Unexpected, Queue  int
	OfferedRPS, ACKRPS, P95MS, ScheduleLagP95MS, QueueP95MS float64
	Rows                                                    int
	Bytes, Capacity                                         int64
	Staging, Reserved                                       int64
	Active, Grants, PendingTransfers                        int
	Calls                                                   int64
	WriterDirect, WriterForwarded, WriterRefreshes          uint64
	ObserverMS, RowCV, MaxRowShare                          float64
	// Summaries mode: rows the root owners currently report versus rows
	// acknowledged, the derived-protocol traffic and the repair job cost.
	SummaryRows, SummaryOwnerConflicts                     int
	SummaryContributes, SummaryGets, InventoryCalls, Cross int64
	UpdateMS                                               float64
	UpdateErrors, UpdateTicks                              int64
	// Derived-summary protocol outcomes summed over vnodes (see
	// indexus.SummaryStats): they separate a stalled repair from a slow one.
	SummaryAccepted, SummaryDroppedNotOwner, SummaryDroppedStale int64
	SummaryPushFailures, SummaryPollFailures                     int64
	SummaryPendingEdges                                          int
	SummaryPollChanged                                           int64
	SummaryFlushMaxMS                                            int64
	ZonesTransferred, ZonesTotal                                 int
}

// CapacityNote states the two synthetic ceilings of a summaries run so an
// over-subscribed configuration is recognised before the queue fills: the
// client side (Little's law: workers over the round trip of a write that may
// be forwarded once) and the simulated machines (service-sleep tokens only —
// slots are released before Bolt Handle, so they do not model durable write
// cost; measured ServiceP95 is the honest ceiling). Both are approximate.
func CapacityNote(c Config) string {
	peak := 0.0
	for _, rate := range c.Rates {
		peak = max(peak, rate)
	}
	var parts []string
	if c.LatencyMS > 0 {
		perWrite := (2*c.LatencyMS + c.MachineServiceMS) / 1000
		clients := float64(c.Workers) / perWrite
		parts = append(parts, fmt.Sprintf("clients≈%.0f/s (%d workers / %.0f ms per forwarded write)", clients, c.Workers, perWrite*1000))
		if clients < peak {
			parts = append(parts, fmt.Sprintf("WARNING peak %.0f/s exceeds the client ceiling; raise -workers to at least %.0f", peak, math.Ceil(peak*perWrite*1.5)))
		}
	}
	if c.MachineSlots > 0 && c.MachineServiceMS > 0 {
		machines := max(c.Machines, 1)
		perMachine := float64(c.MachineSlots) / (c.MachineServiceMS / 1000)
		parts = append(parts, fmt.Sprintf("machine-sleep-tokens≈%.0f/s each (%d slots / %.1f ms sleep only, not Bolt), %.0f/s for the initial %d", perMachine, c.MachineSlots, c.MachineServiceMS, perMachine*float64(machines), machines))
		if perMachine*float64(machines) < peak*2 {
			parts = append(parts, fmt.Sprintf("WARNING peak %.0f/s with forwards and summary traffic can exceed the initial machines' ceiling; expect queueing until spawns open more machines", peak))
		}
	}
	if len(parts) == 0 {
		return ""
	}
	return "capacity: " + strings.Join(parts, "; ")
}

func formatProgress(mesh Sample, nodes []Sample, machines, spawns, blocked int, phase string) string {
	rows := make([]string, 0, len(nodes))
	for _, node := range nodes {
		rows = append(rows, fmt.Sprint(node.Rows))
	}
	return fmt.Sprintf(
		"progress phase=%-8s t=%6.1fs offered=%d ack=%d rejected=%d queue=%d in=%.0f/s ack=%.0f/s @=%d lag=%d owners=%d upd_err=%d sum_acc=%d sum_drop=%d/%d push_fail=%d poll_fail=%d poll_chg=%d pend=%d flush_max=%dms zones=%d/%d vnodes=%d machines=%d spawns=%d blocked=%d moving=%d rows=[%s]",
		phase,
		mesh.Seconds,
		mesh.Scheduled,
		mesh.ACK,
		mesh.Rejected,
		mesh.Queue,
		mesh.OfferedRPS,
		mesh.ACKRPS,
		mesh.SummaryRows,
		max(0, mesh.ACK-mesh.SummaryRows),
		mesh.SummaryOwnerConflicts,
		mesh.UpdateErrors,
		mesh.SummaryAccepted,
		mesh.SummaryDroppedStale,
		mesh.SummaryDroppedNotOwner,
		mesh.SummaryPushFailures,
		mesh.SummaryPollFailures,
		mesh.SummaryPollChanged,
		mesh.SummaryPendingEdges,
		mesh.SummaryFlushMaxMS,
		mesh.ZonesTransferred,
		mesh.ZonesTotal,
		len(nodes),
		machines,
		spawns,
		blocked,
		mesh.PendingTransfers,
		strings.Join(rows, ","),
	)
}

type Result struct {
	QueueRejected, CapacityRejected                 int
	ControlRetries                                  int64
	WriterDirect, WriterForwarded, WriterRefreshes  uint64
	NetworkCalls                                    int64
	SummaryChecked, SummaryMismatches               int
	SummaryConvergedSeconds                         float64
	SummaryFinalLagRows                             int
	SettleSeconds                                   float64
	Convergence                                     []ConvergenceStep
	Spawns                                          []SpawnEvent
	FinalVNodes, FinalMachines                      int
	PostLoadStartSeconds, PostLoadEndSeconds        float64
	PostLoadStartVNodes, PostLoadEndVNodes          int
	SummaryContributes, SummaryGets, InventoryCalls int64
	CrossMachineCalls, UpdateErrors, UpdateTicks    int64
	// WriteCalls counts write requests on the transport; above ACK it measures
	// retries and forwards.
	WriteCalls, MaxWriteHops                        int64
	Platform                                        string
	Config                                          Config
	DatasetSHA256                                   string
	GoVersion                                       string
	Classification                                  string
	Scheduled, ACK, Rejected, Transient, Unexpected int
	LoadSeconds, DurationSeconds                    float64
	ACKPerSecond                                    float64
	// LatencyP95MS and ServiceP95MS cover every ACK of the run: from scheduled
	// arrival and from the moment a worker started the request respectively.
	LatencyP95MS, ServiceP95MS float64
	RowCV, MaxRowShare         float64
	AuditErrors                []string
	OperationalErrors          []string
	Samples                    []Sample
}

func knownTransient(err error) bool {
	return errors.Is(err, cluster.ErrWriteOverload) || errors.Is(err, cluster.ErrFrozen) || errors.Is(err, cluster.ErrNotOwner) || errors.Is(err, cluster.ErrNotReady) || errors.Is(err, cluster.ErrConflict) || errors.Is(err, causal.ErrConflict) || errors.Is(err, causal.ErrDependency) || errors.Is(err, cluster.ErrRhoDiverged)
}
func errorClass(err error) string {
	if err == nil {
		return "ack"
	}
	if errors.Is(err, cluster.ErrDataCapacity) {
		return "capacity"
	}
	if knownTransient(err) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return "unavailable"
	}
	return "unexpected"
}
func percentile(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sort.Float64s(values)
	return values[int(math.Ceil(.95*float64(len(values))))-1]
}
func writeJSON(path string, value any) error {
	b, e := json.MarshalIndent(value, "", "  ")
	if e != nil {
		return e
	}
	return os.WriteFile(path, append(b, '\n'), 0600)
}

// Run never reuses a database or an output directory. Safety auditing runs even
// after overload. No retry receives a new request identity.
func Run(parent context.Context, c Config, d Dataset, dir string) (result Result, err error) {
	return runKeepingFixture(parent, c, d, dir, nil)
}

// runKeepingFixture lets tests inspect the still-open fixture after the audit.
func runKeepingFixture(parent context.Context, c Config, d Dataset, dir string, inspect func(*meshNodes, *Result)) (result Result, err error) {
	result = Result{Config: c, DatasetSHA256: d.Digest(), GoVersion: runtime.Version(), Platform: fmt.Sprintf("%s/%s, %d CPUs", runtime.GOOS, runtime.GOARCH, runtime.NumCPU())}
	if err = c.Validate(); err != nil {
		return result, err
	}
	if len(d.Records) != c.Items {
		return result, fmt.Errorf("dataset size differs from config")
	}
	if err = os.Mkdir(dir, 0755); err != nil {
		return result, err
	}
	if err = writeJSON(filepath.Join(dir, "dataset.json"), d); err != nil {
		return result, err
	}
	if err = writeJSON(filepath.Join(dir, "config.json"), c); err != nil {
		return result, err
	}
	defer func() {
		if err != nil {
			result.OperationalErrors = append(result.OperationalErrors, err.Error())
			result.Classification = "inconclusive"
		}
		if e := writeJSON(filepath.Join(dir, "result.json"), result); e != nil {
			err = errors.Join(err, e)
		}
		if e := report(dir, result); e != nil {
			err = errors.Join(err, e)
		}
	}()
	net, fixture, err := openMesh(c, dir)
	if err != nil {
		return result, err
	}
	defer closeMesh(fixture)
	setup, cancelSetup := context.WithTimeout(parent, time.Duration(c.DrainSeconds*float64(time.Second)))
	defer cancelSetup()
	for i := 1; i < c.Nodes; i++ {
		if err = fixture.join(setup, i); err != nil {
			return result, err
		}
	}
	if err = settle(setup, fixture, c.Nodes); err != nil {
		return result, err
	}
	seeds := make([]string, c.Nodes)
	for i := range c.Nodes {
		seeds[i] = fixture.at(i).service.Self.Host
	}
	client := sourced{net, clientMachine}
	writers := make([]*mesh.Writer, c.Writers)
	for i := range writers {
		writers[i], err = mesh.NewWriter(setup, client, seeds)
		if err != nil {
			return result, err
		}
	}
	collections := datasetCollections(d)
	updates := startUpdates(parent, fixture, time.Duration(c.UpdateSeconds*float64(time.Second)))
	defer updates.stop()
	var planned float64
	for i := range d.Records {
		planned += 1 / Rate(c, i)
	}
	ctx, cancel := context.WithTimeout(parent, time.Duration((planned+c.DrainSeconds)*float64(time.Second)))
	defer cancel()
	spawnCtx, stopSpawns := context.WithTimeout(parent, time.Duration((planned+2*c.DrainSeconds+c.PostLoadSeconds)*float64(time.Second)))
	defer stopSpawns()
	scaling := newScaler(fixture, c, time.Now(), spawnCtx)
	policyCtx := ctx
	if c.PostLoadSeconds > 0 {
		policyCtx = spawnCtx
	}
	scaling.run(policyCtx)
	defer scaling.stop()
	eventFile, err := os.Create(filepath.Join(dir, "events.jsonl"))
	if err != nil {
		return result, err
	}
	defer eventFile.Close()
	buffer := bufio.NewWriter(eventFile)
	encoder := json.NewEncoder(buffer)
	start := time.Now()
	type job struct {
		index   int
		due     time.Time
		offered float64
	}
	var offered atomic.Int64
	jobs := make(chan job, c.Queue)
	events := make(chan Event, c.Queue+c.Workers)
	controls := make(chan error, 1)
	var controlRetries atomic.Int64
	joinStart := make(chan struct{}, 1)
	var wg sync.WaitGroup
	for worker := 0; worker < c.Workers; worker++ {
		writer := writers[worker%len(writers)]
		wg.Go(func() {
			for j := range jobs {
				e := Event{Index: j.index, Scheduled: j.due.Sub(start).Seconds(), Offered: j.offered, Started: time.Since(start).Seconds()}
				begin := time.Now()
				for {
					e.Attempts++
					writeErr := ctx.Err()
					if writeErr == nil {
						_, writeErr = writer.Write(ctx, fmt.Sprintf("bench-%d", j.index), d.Records[j.index])
					}
					e.Status = errorClass(writeErr)
					if writeErr != nil {
						e.Error = writeErr.Error()
					} else {
						e.Error = ""
					}
					if !knownTransient(writeErr) || ctx.Err() != nil {
						break
					}
					// ErrFrozen means a handoff holds the write lock on that
					// disk: spinning every 5ms with hundreds of workers starves
					// the handoff itself. Back off so the move can finish and
					// the rest of the vnode's traffic can ACK again.
					wait := 5 * time.Millisecond
					if errors.Is(writeErr, cluster.ErrFrozen) {
						shift := min(e.Attempts-1, 6)
						wait = (5 * time.Millisecond) << shift
						if wait > 200*time.Millisecond {
							wait = 200 * time.Millisecond
						}
					}
					select {
					case <-ctx.Done():
					case <-time.After(wait):
					}
				}
				e.ServiceMS = float64(time.Since(begin)) / float64(time.Millisecond)
				e.Finished = time.Since(start).Seconds()
				events <- e
			}
		})
	}
	go func() {
		due := start
		for i := range d.Records {
			if i == c.JoinAt && c.JoinAt > 0 {
				joinStart <- struct{}{}
			}
			timer := time.NewTimer(max(time.Duration(0), time.Until(due)))
			select {
			case <-ctx.Done():
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
			case <-timer.C:
			}
			dispatch := time.Since(start).Seconds()
			offered.Add(1)
			select {
			case jobs <- job{i, due, dispatch}:
			default:
				events <- Event{Index: i, Scheduled: due.Sub(start).Seconds(), Offered: dispatch, Started: time.Since(start).Seconds(), Finished: time.Since(start).Seconds(), Status: "queue_full"}
			}
			due = due.Add(time.Duration(float64(time.Second) / Rate(c, i)))
		}
		close(jobs)
		wg.Wait()
		close(events)
	}()
	go func() {
		if c.JoinAt == 0 {
			controls <- nil
			return
		}
		select {
		case <-joinStart:
		case <-ctx.Done():
			controls <- ctx.Err()
			return
		}
		for {
			err := fixture.join(ctx, c.Nodes)
			if !knownTransient(err) || ctx.Err() != nil {
				controls <- err
				return
			}
			controlRetries.Add(1)
			select {
			case <-ctx.Done():
				controls <- ctx.Err()
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	}()
	acked := map[recordIdentity]cluster.Record{}
	var allLatency, allService []float64
	// The event loop only accounts outcomes; observation runs in its own
	// goroutine. A slow observer (full inventory scans grow with the volume)
	// must never delay ACK accounting, or throughput and latency would measure
	// the harness instead of the mesh.
	var mu sync.Mutex
	var latency, lag, queueLatency []float64
	lastTime := 0.0
	lastACK, lastScheduled := 0, 0
	lastProgress := -math.MaxFloat64
	var progressPhase atomic.Int32
	progressInteractive := false
	if info, statErr := os.Stderr.Stat(); statErr == nil {
		progressInteractive = info.Mode()&os.ModeCharDevice != 0
	}
	sample := func(final bool) {
		begin := time.Now()
		mu.Lock()
		now := time.Since(start).Seconds()
		dt := max(now-lastTime, 1e-9)
		offeredCount := int(offered.Load())
		row := Sample{Seconds: now, Scope: "mesh", Scheduled: offeredCount, ACK: result.ACK, Rejected: result.Rejected, Transient: result.Transient, Unexpected: result.Unexpected, Queue: len(jobs), OfferedRPS: float64(offeredCount-lastScheduled) / dt, ACKRPS: float64(result.ACK-lastACK) / dt, P95MS: percentile(latency), ScheduleLagP95MS: percentile(lag), QueueP95MS: percentile(queueLatency), Calls: net.calls.Load()}
		latency, lag, queueLatency = nil, nil, nil
		lastTime, lastACK, lastScheduled = now, result.ACK, offeredCount
		mu.Unlock()
		row.SummaryContributes, row.SummaryGets, row.InventoryCalls, row.Cross = net.contributes.Load(), net.gets.Load(), net.inventory.Load(), net.cross.Load()
		if c.Summaries {
			row.SummaryRows, row.SummaryOwnerConflicts = rootRows(fixture.nodes(), collections)
			row.UpdateMS, row.UpdateErrors, row.UpdateTicks = updates.snapshot()
		}
		views := map[causal.Digest]bool{}
		var rowSquares float64
		maxRows := 0
		writerViews := map[causal.Digest]bool{}
		for _, writer := range writers {
			stats := writer.Stats()
			writerViews[stats.Digest] = true
			row.WriterDirect += stats.Direct
			row.WriterForwarded += stats.Forwarded
			row.WriterRefreshes += stats.Refreshes
		}
		row.WriterViewVariants = len(writerViews)
		var observed []Sample
		var problems, violations []string
		members := fixture.snapshot()
		for _, member := range members {
			s := member.service
			node := Sample{Seconds: now, Scope: "node", Node: s.Self.Host, VNode: s.Self.VNode}
			capacity, usage, e := s.Store.CapacityUsage()
			if e != nil {
				problems = append(problems, e.Error())
				continue
			}
			node.Capacity = capacity
			node.Bytes = usage.PhysicalLoad()
			node.Staging = usage.Staging
			node.Reserved = usage.ReservedIncoming
			if member.node != nil {
				stats := member.node.SummaryStats()
				node.SummaryAccepted, node.SummaryDroppedNotOwner, node.SummaryDroppedStale = stats.Accepted, stats.DroppedNotOwner, stats.DroppedStaleHolder
				node.SummaryPushFailures, node.SummaryPollFailures = stats.PushFailures, stats.PollFailures
				row.SummaryAccepted += stats.Accepted
				row.SummaryDroppedNotOwner += stats.DroppedNotOwner
				row.SummaryDroppedStale += stats.DroppedStaleHolder
				row.SummaryPushFailures += stats.PushFailures
				row.SummaryPollFailures += stats.PollFailures
				row.SummaryPendingEdges += stats.PendingEdges
				row.SummaryPollChanged += stats.PollChanged
				row.SummaryFlushMaxMS = max(row.SummaryFlushMaxMS, stats.FlushMaxMS)
			}
			var zones []zoneRows
			if member.node != nil && !final {
				// In summaries mode the derived cache gives per-zone live rows from
				// memory; decoding the whole disk every interval would dominate the
				// run past ~10^5 rows. The final sample and the audit still read disk.
				for key, rows := range member.node.OwnedZoneRows() {
					zone, e := indexus.NewZoneKey(key.Collection, key.Location)
					if e != nil {
						continue
					}
					node.Rows += rows
					zones = append(zones, zoneRows{id: zone.ID, rows: rows})
				}
			} else {
				inventory, e := s.Store.Inventory(false)
				if e != nil {
					problems = append(problems, e.Error())
					continue
				}
				zones = make([]zoneRows, 0, len(inventory))
				for _, snap := range inventory {
					live := 0
					for _, record := range snap.Records {
						if !record.Deleted {
							live++
						}
					}
					node.Rows += live
					zones = append(zones, zoneRows{id: snap.Zone.ID, rows: live})
				}
			}
			scaling.observe(s.Self.Host, node.Rows, zoneWeights(zones))
			replica, e := s.Store.CausalRouting()
			if e != nil {
				problems = append(problems, e.Error())
				continue
			}
			node.Active = replica.Current().Len()
			views[replica.Digest()] = true
			row.Active = max(row.Active, node.Active)
			stats := replica.Stats()
			node.Grants, node.PendingTransfers = stats.InstalledGrants, stats.PendingTransfers
			node.ZonesTotal, node.ZonesTransferred = stats.ZonesTotal, stats.ZonesTransferred
			if node.Bytes > node.Capacity {
				violations = append(violations, "capacity exceeded: "+node.Node)
			}
			row.Rows += node.Rows
			rowSquares += float64(node.Rows * node.Rows)
			maxRows = max(maxRows, node.Rows)
			row.Bytes += node.Bytes
			row.Staging += node.Staging
			row.PendingTransfers += node.PendingTransfers
			row.ZonesTransferred += node.ZonesTransferred
			row.ZonesTotal += node.ZonesTotal
			observed = append(observed, node)
		}
		row.ViewVariants = len(views)
		if count := len(members); row.Rows > 0 && count > 0 {
			mean := float64(row.Rows) / float64(count)
			row.RowCV = math.Sqrt(max(0, rowSquares/float64(count)-mean*mean)) / mean
			row.MaxRowShare = float64(maxRows) / float64(row.Rows)
		}
		row.ObserverMS = float64(time.Since(begin)) / float64(time.Millisecond)
		machineIDs := map[int]bool{}
		for _, member := range members {
			machineIDs[member.machine] = true
		}
		successfulSpawns := 0
		blockedSpawns := 0
		for _, event := range scaling.spawns() {
			if event.Name != "" && event.Error == "" {
				successfulSpawns++
			} else if event.Error != "" {
				blockedSpawns++
			}
		}
		row.Machines = len(machineIDs)
		row.Phase = benchmarkPhase(progressPhase.Load())
		showProgress := c.ProgressSeconds > 0 && (final || now-lastProgress >= c.ProgressSeconds)
		if showProgress {
			lastProgress = now
		}
		mu.Lock()
		result.OperationalErrors = append(result.OperationalErrors, problems...)
		result.AuditErrors = append(result.AuditErrors, violations...)
		if row.Rows > 0 {
			result.RowCV, result.MaxRowShare = row.RowCV, row.MaxRowShare
		}
		result.Samples = append(result.Samples, observed...)
		result.Samples = append(result.Samples, row)
		mu.Unlock()
		if showProgress {
			line := formatProgress(row, observed, len(machineIDs), successfulSpawns, blockedSpawns, row.Phase)
			if progressInteractive {
				fmt.Fprintf(os.Stderr, "\r\x1b[2K%s", line)
				if final {
					fmt.Fprintln(os.Stderr)
				}
			} else {
				fmt.Fprintln(os.Stderr, line)
			}
		}
	}
	observing := make(chan struct{})
	var observer sync.WaitGroup
	observer.Add(1)
	go func() {
		defer observer.Done()
		ticker := time.NewTicker(time.Duration(c.SampleSeconds * float64(time.Second)))
		defer ticker.Stop()
		for {
			select {
			case <-observing:
				return
			case <-ticker.C:
				sample(false)
			}
		}
	}()
	for e := range events {
		if encodeErr := encoder.Encode(e); encodeErr != nil {
			mu.Lock()
			result.OperationalErrors = append(result.OperationalErrors, encodeErr.Error())
			mu.Unlock()
		}
		mu.Lock()
		result.Scheduled++
		lag = append(lag, max(0, (e.Offered-e.Scheduled)*1000))
		queueLatency = append(queueLatency, max(0, (e.Started-e.Offered)*1000))
		switch e.Status {
		case "ack":
			result.ACK++
			acked[recordKey(d.Records[e.Index])] = d.Records[e.Index]
			latency = append(latency, (e.Finished-e.Scheduled)*1000)
			allLatency = append(allLatency, (e.Finished-e.Scheduled)*1000)
			allService = append(allService, e.ServiceMS)
		case "unexpected":
			result.Unexpected++
		case "capacity":
			result.Rejected++
			result.CapacityRejected++
		case "queue_full":
			result.Rejected++
			result.QueueRejected++
		default:
			result.Transient++
		}
		mu.Unlock()
	}
	progressPhase.Store(1)
	// The observer keeps appending to result.OperationalErrors under mu until
	// observer.Wait below; every append from this goroutine before that point
	// must take the same lock.
	noteOperational := func(message string) {
		mu.Lock()
		result.OperationalErrors = append(result.OperationalErrors, message)
		mu.Unlock()
	}
	if flushErr := buffer.Flush(); flushErr != nil {
		noteOperational(flushErr.Error())
	}
	result.LoadSeconds = time.Since(start).Seconds()
	loadEnd := time.Now()
	result.ACKPerSecond = float64(result.ACK) / max(result.LoadSeconds, 1e-9)
	result.LatencyP95MS, result.ServiceP95MS = percentile(allLatency), percentile(allService)
	if controlErr := <-controls; controlErr != nil {
		noteOperational("join: " + controlErr.Error())
	}
	if c.PostLoadSeconds > 0 {
		progressPhase.Store(4)
		result.PostLoadStartSeconds = time.Since(start).Seconds()
		result.PostLoadStartVNodes = fixture.len()
		timer := time.NewTimer(time.Duration(c.PostLoadSeconds * float64(time.Second)))
		select {
		case <-parent.Done():
			noteOperational("post-load observation: " + parent.Err().Error())
		case <-timer.C:
		}
		timer.Stop()
		result.PostLoadEndSeconds = time.Since(start).Seconds()
		result.PostLoadEndVNodes = fixture.len()
		progressPhase.Store(1)
	}
	// Scaling decisions stop after the optional post-load observation. Stop
	// waits for every joiner to cover its cell: a region moving during the audit would slip under
	// the oracle's feet.
	scaling.stop()
	result.Spawns = scaling.spawns()
	result.FinalVNodes = fixture.len()
	result.FinalMachines = scaling.machines
	for _, event := range result.Spawns {
		// An atomic zone that offers no safe fork is a planning outcome the
		// report lists; a joiner that failed to activate or to cover its cell
		// is an operational error.
		if event.Name == "" {
			continue
		}
		switch {
		case event.Error != "":
			noteOperational("spawn: " + event.Error)
		case !event.Acquired:
			noteOperational("spawn " + event.Name + ": acquisition failed: " + event.AcquireError)
		}
	}
	// A fresh recovery budget tests drain/recovery separately from offered load.
	recovery, stop := context.WithTimeout(parent, time.Duration(c.DrainSeconds*float64(time.Second)))
	defer stop()
	active := fixture.len()
	result.SummaryConvergedSeconds = -1
	if c.Summaries {
		// Measure root freshness first, while the background cadence still runs
		// as in production; settle and the full audit come afterwards.
		result.SummaryConvergedSeconds, result.SummaryFinalLagRows, result.Convergence = converge(recovery, fixture, collections, loadEnd, updates)
		if remaining := time.Duration(c.QuietSeconds*float64(time.Second)) - time.Since(loadEnd); remaining > 0 {
			timer := time.NewTimer(remaining)
			select {
			case <-recovery.Done():
				if !timer.Stop() {
					<-timer.C
				}
			case <-timer.C:
			}
		}
		updates.stop()
		if result.SummaryConvergedSeconds < 0 {
			noteOperational(fmt.Sprintf("summaries did not converge within drain: root lags %d rows", result.SummaryFinalLagRows))
		}
	}
	progressPhase.Store(2)
	settleStart := time.Now()
	settled := true
	if e := settle(recovery, fixture, active); e != nil {
		settled = false
		noteOperational("settle: " + e.Error())
	}
	result.SettleSeconds = time.Since(settleStart).Seconds()
	if c.Summaries {
		// Maintenance may have moved regions; production runs Update after it.
		updates.runOnce(recovery, fixture)
	}
	progressPhase.Store(3)
	close(observing)
	observer.Wait()
	result.ControlRetries = controlRetries.Load()
	result.NetworkCalls = net.calls.Load()
	result.SummaryContributes, result.SummaryGets, result.InventoryCalls, result.CrossMachineCalls = net.contributes.Load(), net.gets.Load(), net.inventory.Load(), net.cross.Load()
	result.WriteCalls, result.MaxWriteHops = net.writes.Load(), net.maxHops.Load()
	_, result.UpdateErrors, result.UpdateTicks = updates.snapshot()
	for _, writer := range writers {
		stats := writer.Stats()
		result.WriterDirect += stats.Direct
		result.WriterForwarded += stats.Forwarded
		result.WriterRefreshes += stats.Refreshes
	}
	audit(fixture.services(), acked, d, &result)
	if c.Summaries {
		if settled {
			summaryAudit(fixture, &result, d.Records)
		} else {
			// Until Rebalance completes, a region can still be held by its former
			// authority while the XOR view already names the new owner; the derived
			// tree then legitimately disagrees with the durable inventory. That is
			// an unsettled run, not evidence against the counters.
			result.OperationalErrors = append(result.OperationalErrors, "summary audit skipped: authority did not settle within the drain budget")
		}
	}
	if inspect != nil {
		inspect(fixture, &result)
	}
	sample(true)
	result.DurationSeconds = time.Since(start).Seconds()
	result.Classification = "pass"
	if len(result.OperationalErrors) > 0 || result.Transient > 0 {
		result.Classification = "inconclusive"
	}
	if result.Rejected > 0 && result.Classification == "pass" {
		result.Classification = "saturation_candidate"
	}
	if result.Unexpected > 0 || len(result.AuditErrors) > 0 || result.SummaryMismatches > 0 {
		result.Classification = "bug"
	}
	return result, nil
}
func audit(nodes []*mesh.Service, acked map[recordIdentity]cluster.Record, d Dataset, result *Result) {
	actual := map[recordIdentity]cluster.Record{}
	complete := true
	valid := map[recordIdentity]cluster.Record{}
	for _, r := range d.Records {
		valid[recordKey(r)] = r
	}
	for _, s := range nodes {
		rows, err := s.Store.CausalInventory()
		if err != nil {
			complete = false
			result.OperationalErrors = append(result.OperationalErrors, "audit unavailable: "+err.Error())
			continue
		}
		for _, snap := range rows {
			for _, r := range snap.Records {
				key := recordKey(r)
				if _, exists := actual[key]; exists {
					result.AuditErrors = append(result.AuditErrors, "duplicate authoritative row: "+key.String())
				}
				if !reflect.DeepEqual(valid[key], r) {
					result.AuditErrors = append(result.AuditErrors, "unexpected payload: "+key.String())
				}
				actual[key] = r
			}
		}
	}
	// Inaccessibility is not proof of lost data. Preserve uncertainty until a
	// complete authoritative inventory can be obtained.
	if complete {
		for id, want := range acked {
			if !reflect.DeepEqual(actual[id], want) {
				result.AuditErrors = append(result.AuditErrors, "ACK missing or changed: "+id.String())
			}
		}
	}
}

// benchmarkPhase labels observation only; it never participates in authority.
func benchmarkPhase(phase int32) string {
	switch phase {
	case 1:
		return "drain"
	case 2:
		return "settle"
	case 3:
		return "audit"
	case 4:
		return "post-load"
	default:
		return "load"
	}
}
