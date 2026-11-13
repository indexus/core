// Command benchmark runs incremental durable-core load scenarios and slow replays.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"html"
	"math"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/pprof"
	"strconv"
	"strings"
	"time"

	"github.com/indexus/go-indexus-core/internal/benchmark"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	profiles := flag.String("profiles", "optimistic,normal,pessimistic,adversarial", "Dataset families")
	volumes := flag.String("volumes", "100,1000", "Increasing operation counts")
	rates := flag.String("rates", "25,100,400", "Equal-count arrival-rate stages, op/s")
	csv := flag.String("density", "../dashboard/data/world_density_100k.csv", "Empirical lat,lng CSV for pessimistic profile")
	output := flag.String("out", filepath.Join(".local", "benchmarks", time.Now().Format("20060102-150405")), "Fresh output directory")
	replay := flag.String("dataset", "", "Replay an existing dataset.json; profile/volume lists ignored")
	seed := flag.Int64("seed", 22, "Deterministic workload seed")
	nodes := flag.Int("nodes", 2, "Initially active nodes; one vnode per node")
	nodeCounts := flag.String("node-counts", "", "Scaling matrix, for example 1,2,4,8; overrides nodes")
	join := flag.Float64("join-fraction", 0.5, "Join an extra node at this workload fraction; 0 disables")
	capacity := flag.Int64("capacity", 64<<20, "Encoded-data byte budget per node")
	workers := flag.Int("workers", 4, "Bounded write concurrency")
	writers := flag.Int("writers", 4, "Independent topology-aware writers (at most workers)")
	writersPerNode := flag.Int("writers-per-node", 0, "When positive, derive writers from each node count")
	workersPerNode := flag.Int("workers-per-node", 0, "When positive, derive workers from each node count")
	scaleRates := flag.Bool("scale-rates", false, "Multiply every requested rate by the node count")
	queue := flag.Int("queue", 64, "Bounded pending arrivals; overflow recorded")
	storageMode := flag.String("storage", "durable-batch", "durable, durable-batch, logical or logical-batch")
	batchMS := flag.Float64("batch-ms", 2, "Maximum Bolt group-commit delay in batched storage modes")
	drain := flag.Float64("drain", 30, "Recovery/drain budget, seconds")
	postLoad := flag.Float64("post-load-seconds", 0, "Keep the scaling policy active without new writes before final settle; does not enable cold execution")
	quiet := flag.Float64("quiet-seconds", 30, "Minimum no-insert stabilization period after load")
	sample := flag.Float64("sample", 0.5, "Observation interval, seconds")
	progress := flag.Float64("progress-seconds", 5, "Live CLI preview cadence; 0 disables")
	slow := flag.Float64("slow-factor", 0.25, "Replay non-passing runs at multiplied rates; 0 disables")
	summaries := flag.Bool("summaries", false, "Drive the full indexus.Node path with derived counters and verify every prefix")
	machines := flag.Int("machines", 0, "Simulated machines hosting the vnodes round-robin (summaries mode)")
	latency := flag.Float64("latency-ms", 0, "One-way delay injected on every cross-machine exchange, clients included (summaries mode)")
	machineSlots := flag.Int("machine-slots", 0, "Concurrent requests per simulated machine; 0 disables the limit")
	machineService := flag.Float64("machine-service-ms", 0, "Minimum service time while a simulated machine slot is held")
	updateEvery := flag.Float64("update-seconds", 1, "Worker Update cadence for the summary repair path during load (summaries mode)")
	vnodesPerMachine := flag.Int("vnodes-per-machine", 0, "Initial vnodes per machine; overrides nodes when machines > 0")
	itemsPerVNode := flag.Int("items-per-vnode", 0, "Scaling trigger: observed live rows per vnode before a split; 0 disables scaling")
	maxVNodesPerMachine := flag.Int("max-vnodes-per-machine", 4, "Slots per simulated machine for spawned vnodes")
	maxMachines := flag.Int("max-machines", 0, "Machines the policy may open; 0 removes the explicit ceiling")
	maxAcquiring := flag.Int("max-acquiring", 0, "Maximum simultaneous cell acquisitions in provisioning policy; 0 is unrestricted")
	scaleEvery := flag.Float64("scale-seconds", 1, "Scaling policy cadence when items-per-vnode is set")
	delegation := flag.Int("delegation", 2000, "indexus per-set delegation threshold in summaries mode")
	cpuProfile := flag.String("cpuprofile", "", "Write a CPU profile of the whole suite to this file")
	flag.Parse()
	if *cpuProfile != "" {
		f, err := os.Create(*cpuProfile)
		if err != nil {
			return err
		}
		defer f.Close()
		if err := pprof.StartCPUProfile(f); err != nil {
			return err
		}
		defer pprof.StopCPUProfile()
	}
	if math.IsNaN(*join) || math.IsNaN(*slow) || *join < 0 || *join >= 1 || *slow < 0 || *slow >= 1 {
		return fmt.Errorf("join-fraction and slow-factor must be in [0,1)")
	}
	var ramp []float64
	for _, part := range strings.Split(*rates, ",") {
		n, e := strconv.ParseFloat(part, 64)
		if e != nil {
			return e
		}
		ramp = append(ramp, n)
	}
	sizes := []int{*nodes}
	if *nodeCounts != "" {
		sizes = nil
		for _, part := range strings.Split(*nodeCounts, ",") {
			n, e := strconv.Atoi(part)
			if e != nil {
				return e
			}
			sizes = append(sizes, n)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := os.MkdirAll(filepath.Dir(*output), 0755); err != nil {
		return err
	}
	if err := os.Mkdir(*output, 0755); err != nil {
		return err
	}
	type entry struct {
		Directory, Dataset, Classification, Replay, Diagnosis, Storage string
		Profile                                                        string
		Nodes, Writers, Machines                                       int
		Items                                                          int
		Rates                                                          []float64
		ACKPerSecond, LatencyP95MS                                     float64
		Summaries                                                      bool
		FinalVNodes, FinalMachines, Spawns                             int
		SummaryConvergedSeconds                                        float64
		SummaryChecked, SummaryMismatches                              int
		SummaryContributes, SummaryGets, InventoryCalls                int64
	}
	var entries []entry
	failed := false
	save := func() error {
		b, e := json.MarshalIndent(entries, "", "  ")
		if e != nil {
			return e
		}
		if err := os.WriteFile(filepath.Join(*output, "suite.json"), b, 0600); err != nil {
			return err
		}
		var page strings.Builder
		page.WriteString("<!doctype html><meta charset='utf-8'><title>Indexus — benchmark suite</title><style>body{font:16px system-ui;max-width:1400px;margin:40px auto}td,th{padding:10px;border-bottom:1px solid #ddd;text-align:left}</style><h1>Indexus — benchmarks incrémentaux</h1><p>Transport mémoire, stockage Bolt, un vnode par nœud. En mode compteurs, les vnodes sont répartis sur des machines simulées avec latence injectée, et chaque préfixe de l’arbre dérivé est vérifié contre les enregistrements autoritaires. Les replays conservent le dataset ; les ordonnancements concurrents peuvent différer.</p><table><tr><th>Run</th><th>Nœuds</th><th>Machines</th><th>Fin (vnodes / machines / spawns)</th><th>Writers</th><th>Stockage</th><th>Débits</th><th>ACK/s</th><th>p95 ms</th><th>Efficacité</th><th>Compteurs</th><th>Convergence @</th><th>RPC résumés</th><th>Résultat</th><th>Replay réduit</th><th>Diagnostic</th></tr>")
		for _, r := range entries {
			baselineRate, baselineNodes := r.ACKPerSecond, r.Nodes
			for _, candidate := range entries {
				if candidate.Profile == r.Profile && candidate.Items == r.Items && candidate.Summaries == r.Summaries && candidate.Nodes < baselineNodes {
					baselineRate, baselineNodes = candidate.ACKPerSecond, candidate.Nodes
				}
			}
			efficiency := r.ACKPerSecond / max(baselineRate*float64(r.Nodes)/float64(baselineNodes), 1e-9)
			counters, convergence, rpc := "—", "—", "—"
			if r.Summaries {
				counters = fmt.Sprintf("%d préfixes, %d écarts", r.SummaryChecked, r.SummaryMismatches)
				convergence = "non convergé"
				if r.SummaryConvergedSeconds >= 0 {
					convergence = fmt.Sprintf("%.2f s", r.SummaryConvergedSeconds)
				}
				rpc = fmt.Sprintf("%d push · %d get · %d inventaires", r.SummaryContributes, r.SummaryGets, r.InventoryCalls)
			}
			fmt.Fprintf(&page, "<tr><td><a href='%s/report.html'>%s</a></td><td>%d</td><td>%d</td><td>%d / %d / %d</td><td>%d</td><td>%s</td><td>%v</td><td>%.1f</td><td>%.1f</td><td>%.0f%%</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>", html.EscapeString(r.Directory), html.EscapeString(r.Directory), r.Nodes, max(r.Machines, 1), r.FinalVNodes, max(r.FinalMachines, 1), r.Spawns, r.Writers, html.EscapeString(r.Storage), r.Rates, r.ACKPerSecond, r.LatencyP95MS, efficiency*100, counters, convergence, rpc, html.EscapeString(r.Classification))
			if r.Replay != "" {
				fmt.Fprintf(&page, "<a href='%s/report.html'>rapport lent</a>", html.EscapeString(r.Replay))
			}
			fmt.Fprintf(&page, "</td><td>%s</td></tr>", html.EscapeString(r.Diagnosis))
		}
		page.WriteString("</table><p>L’efficacité compare les ACK/s au plus petit nombre de nœuds du même profil, volume et mode ; elle n’est interprétable qu’entre runs sans refus. Le p95 est la latence globale de la charge depuis l’heure prévue, latence injectée comprise. Les résultats bruts sont dans suite.json, les rapports individuels contiennent les courbes et les compteurs par nœud/vnode.</p>")
		return os.WriteFile(filepath.Join(*output, "index.html"), []byte(page.String()), 0600)
	}
	for _, profile := range strings.Split(*profiles, ",") {
		for _, amount := range strings.Split(*volumes, ",") {
			for _, nodeCount := range sizes {
				count, e := strconv.Atoi(amount)
				if e != nil {
					return e
				}
				runRates := append([]float64(nil), ramp...)
				if *scaleRates {
					for i := range runRates {
						runRates[i] *= float64(nodeCount)
					}
				}
				runWorkers, runWriters := *workers, *writers
				if *workersPerNode > 0 {
					runWorkers = *workersPerNode * nodeCount
				}
				if *writersPerNode > 0 {
					runWriters = *writersPerNode * nodeCount
				}
				c := benchmark.Config{Profile: profile, Seed: *seed, Items: count, Rates: runRates, Nodes: nodeCount, Capacity: *capacity, Workers: runWorkers, Writers: runWriters, Queue: *queue, StorageMode: *storageMode, BatchMS: *batchMS, DrainSeconds: *drain, SampleSeconds: *sample, DensityCSV: *csv}
				c.QuietSeconds = min(*quiet, *drain)
				c.PostLoadSeconds = *postLoad
				c.ProgressSeconds = *progress
				c.Machines, c.LatencyMS = *machines, *latency
				c.MachineSlots, c.MachineServiceMS = *machineSlots, *machineService
				if *machines > 0 && *vnodesPerMachine > 0 {
					c.Nodes = *machines * *vnodesPerMachine
				}
				if *summaries {
					c.Summaries, c.UpdateSeconds, c.Delegation = true, *updateEvery, *delegation
				}
				if *itemsPerVNode > 0 {
					c.ItemsPerVNode, c.MaxVNodesPerMachine, c.ScaleSeconds = *itemsPerVNode, *maxVNodesPerMachine, *scaleEvery
					c.MaxMachines = *maxMachines
					c.MaxAcquiring = *maxAcquiring
				}
				var d benchmark.Dataset
				if *replay != "" {
					raw, e := os.ReadFile(*replay)
					if e != nil {
						return e
					}
					if e = json.Unmarshal(raw, &d); e != nil {
						return e
					}
					c.Profile, c.Seed, c.Items = d.Profile, d.Seed, len(d.Records)
				} else {
					d, e = benchmark.Generate(c)
					if e != nil {
						return e
					}
				}
				c.JoinAt = int(float64(c.Items) * *join)
				name := fmt.Sprintf("%02d-%s-%d", len(entries)+1, c.Profile, c.Items)
				if len(sizes) > 1 {
					name += fmt.Sprintf("-n%d", c.Nodes)
				}
				if c.Summaries {
					name += fmt.Sprintf("-m%d-sum", max(c.Machines, 1))
				}
				dir := filepath.Join(*output, name)
				fmt.Println("running", dir)
				if note := benchmark.CapacityNote(c); note != "" {
					fmt.Fprintln(os.Stderr, note)
				}
				result, e := benchmark.Run(ctx, c, d, dir)
				if e != nil {
					return e
				}
				row := entry{Directory: name, Dataset: result.DatasetSHA256, Classification: result.Classification, Profile: c.Profile, Nodes: c.Nodes, Writers: c.Writers, Machines: c.Machines, Storage: c.StorageMode, Items: c.Items, Rates: c.Rates, ACKPerSecond: result.ACKPerSecond, LatencyP95MS: result.LatencyP95MS, Summaries: c.Summaries, FinalVNodes: result.FinalVNodes, FinalMachines: result.FinalMachines, Spawns: len(result.Spawns), SummaryConvergedSeconds: result.SummaryConvergedSeconds, SummaryChecked: result.SummaryChecked, SummaryMismatches: result.SummaryMismatches, SummaryContributes: result.SummaryContributes, SummaryGets: result.SummaryGets, InventoryCalls: result.InventoryCalls}
				if result.Classification != "pass" && *slow > 0 && ctx.Err() == nil {
					slower := c
					slower.Rates = append([]float64(nil), c.Rates...)
					for i := range slower.Rates {
						slower.Rates[i] *= *slow
					}
					row.Replay = name + "-slow"
					fmt.Println("replaying", row.Replay)
					second, e := benchmark.Run(ctx, slower, d, filepath.Join(*output, row.Replay))
					if e != nil {
						return e
					}
					row.Diagnosis = benchmark.Diagnose(result, second)
				}
				failed = failed || row.Classification == "bug" || strings.HasPrefix(row.Diagnosis, "bug:") || strings.HasPrefix(row.Diagnosis, "inconclusive:") || (row.Classification == "inconclusive" && row.Replay == "")
				entries = append(entries, row)
				if e = save(); e != nil {
					return e
				}
				if *replay != "" {
					if failed {
						return fmt.Errorf("benchmark has a bug or unresolved outcome; see suite.json")
					}
					return nil
				}
				if ctx.Err() != nil {
					return ctx.Err()
				}
			}
		}
	}
	if failed {
		return fmt.Errorf("benchmark has a bug or unresolved outcome; see suite.json")
	}
	return nil
}
