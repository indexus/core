// experiment drives and observes a live network: see docs/benchmarks/p2p-experiment.md.
//
//	experiment load    -targets URL,... -issuer URL -scenario normal -rate 200 -duration 5m -out DIR
//	experiment observe -monitors URL,... -every 2s -duration 10m -out DIR
//	experiment audit   -targets URL,... -monitors URL,... -issuer URL -out DIR
//
// load writes DIR/load.jsonl (one line per second) and DIR/acked.jsonl (every
// acknowledged key). observe writes DIR/metrics.jsonl. audit writes DIR/audit.json
// and exits 1 when a safety check fails.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/bits"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/indexus/go-indexus-core/indexus"
	"github.com/indexus/go-indexus-core/internal/adapter/meshhttp"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: experiment load|observe|audit|agent|ca|sentinel|loadagent [flags]")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var err error
	switch os.Args[1] {
	case "load":
		err = load(ctx, os.Args[2:])
	case "observe":
		err = observe(ctx, os.Args[2:])
	case "audit":
		err = audit(ctx, os.Args[2:])
	case "agent":
		err = agent(ctx, os.Args[2:])
	case "ca":
		err = caCommand(os.Args[2:])
	case "sentinel":
		err = sentinel(ctx, os.Args[2:])
	case "loadagent":
		err = loadAgent(ctx, os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// client reaches nodes like the mesh does (meshhttp.NewTransport): over TCP
// in this build, which links no QUIC stack; trust comes from SSL_CERT_FILE.
var client = &http.Client{Timeout: 30 * time.Second, Transport: meshhttp.NewTransport(&http.Transport{ForceAttemptHTTP2: true, MaxIdleConnsPerHost: 256, MaxConnsPerHost: 512})}

func split(list string) []string {
	var out []string
	for _, s := range strings.Split(list, ",") {
		if s = strings.TrimRight(strings.TrimSpace(s), "/"); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func token(issuer string) (string, error) {
	body := bytes.NewBufferString(`{"client_id":"experiment","scopes":["read","write"]}`)
	res, err := client.Post(issuer+"/v1/issue/token", "application/json", body)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	var out struct{ Token string }
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil || out.Token == "" {
		return "", fmt.Errorf("issuer token: %v", err)
	}
	return out.Token, nil
}

// ---------------------------------------------------------------- load

// key is one write. Collections and locations are 16-character identifiers
// (a collection may not be shorter than the location it holds).
type key struct {
	Collection string `json:"c"`
	Location   string `json:"l"`
	ID         string `json:"i"`
}

const alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_"

func randomLocation(rng *rand.Rand, prefix string, n int) string {
	b := []byte(prefix)
	for len(b) < n {
		b = append(b, alphabet[rng.IntN(len(alphabet))])
	}
	return string(b)
}

// scenario returns the key for write number i at elapsed time t, and whether
// it belongs to the scenario's hot part.
type scenario func(rng *rand.Rand, i int64, t time.Duration) (key, bool)

// Collections are named <tag><kind><number>, 16 characters: each run writes
// only its own collections, so an audit can count them exactly.
func makeScenario(name, tag string, collections int, spikeStart, spikeLength time.Duration, duration time.Duration) (scenario, error) {
	named := func(kind string, n int) string { return fmt.Sprintf("%s%s%0*d", tag, kind, 16-len(tag)-len(kind), n) }
	hotCollection, deepCollection := named("h", 0), named("d", 0)
	uniform := func(rng *rand.Rand, i int64) key {
		return key{Collection: named("u", rng.IntN(collections)), Location: randomLocation(rng, "", 16), ID: fmt.Sprint("w", i)}
	}
	switch name {
	case "normal", "steps", "ramp":
		return func(rng *rand.Rand, i int64, _ time.Duration) (key, bool) { return uniform(rng, i), false }, nil
	case "spike":
		// The extra arrivals of the spike window all land under one prefix.
		return func(rng *rand.Rand, i int64, t time.Duration) (key, bool) {
			if t >= spikeStart && t < spikeStart+spikeLength && i%2 == 0 {
				return key{Collection: hotCollection, Location: randomLocation(rng, "Hot", 16), ID: fmt.Sprint("w", i)}, true
			}
			return uniform(rng, i), false
		}, nil
	case "hot":
		// One atomic zone: the single-zone ceiling.
		return func(_ *rand.Rand, i int64, _ time.Duration) (key, bool) {
			return key{Collection: hotCollection, Location: "HotHotHotHotHotH", ID: fmt.Sprint("w", i)}, true
		}, nil
	case "deep":
		// Keys share a prefix that lengthens over the run: an ever deeper trie.
		return func(rng *rand.Rand, i int64, t time.Duration) (key, bool) {
			depth := 1 + int(15*t/max(duration, time.Second))
			return key{Collection: deepCollection, Location: randomLocation(rng, strings.Repeat("D", depth), 16), ID: fmt.Sprint("w", i)}, true
		}, nil
	}
	return nil, fmt.Errorf("unknown scenario %q (normal, spike, steps, ramp, hot, deep)", name)
}

// stepLevel is the steps scenario's rate multiplier at t: a plateau at the
// base rate, then for each step a linear ramp to factor times the previous
// level and a plateau there.
func stepLevel(t time.Duration, factor float64, ramp, plateau time.Duration) float64 {
	level := 1.0
	if t < plateau {
		return level
	}
	t -= plateau
	for period := ramp + plateau; t >= period; t -= period {
		level *= factor
	}
	if t < ramp {
		return level * (1 + (factor-1)*float64(t)/float64(max(ramp, time.Nanosecond)))
	}
	return level * factor
}

// rampLevel is the ramp scenario's rate multiplier at t (RAMP-1): held at 1
// for hold, then doubled every period. Within a period the first share of
// the doubling is linear and the rest is one jump at the period's end:
// share 1 is a continuous linear ramp to 2x, share 0 an instant 2x step
// (DynamoDB on demand absorbs 2x its previous peak at once), 0.5 grows +50%
// linearly then jumps +33%.
func rampLevel(t time.Duration, period, hold time.Duration, share float64) float64 {
	if t < hold || period <= 0 {
		return 1
	}
	t -= hold
	k := int(t / period)
	f := float64(t%period) / float64(period)
	return math.Ldexp(1+min(max(share, 0), 1)*f, k)
}

// knee is the ramp scenario's stop rule: the load stops once fewer than
// below of the writes offered over the last window seconds were
// acknowledged (shed arrivals count as not acknowledged). It never fires in
// the first window of the run.
type knee struct {
	below          float64
	window         int
	offered, acked []int64
}

func (k *knee) add(offered, acked int64) bool {
	if k.below <= 0 || k.window <= 0 {
		return false
	}
	k.offered, k.acked = append(k.offered, offered), append(k.acked, acked)
	if len(k.offered) <= k.window {
		return false
	}
	var o, a int64
	for i := len(k.offered) - k.window; i < len(k.offered); i++ {
		o, a = o+k.offered[i], a+k.acked[i]
	}
	return o > 0 && float64(a) < k.below*float64(o)
}

// histogram mirrors internal/metrics: bucket i holds [2^(i-1), 2^i) µs.
type histogram [40]atomic.Int64

func (h *histogram) observe(d time.Duration) {
	i := bits.Len64(uint64(d / time.Microsecond))
	h[min(i, len(h)-1)].Add(1)
}

func (h *histogram) drain() []int64 {
	out := make([]int64, len(h))
	last := 0
	for i := range h {
		if out[i] = h[i].Swap(0); out[i] != 0 {
			last = i + 1
		}
	}
	return out[:last]
}

type second struct {
	T        float64        `json:"t"`
	Rate     float64        `json:"offered_rate"`
	Offered  int64          `json:"offered"`
	Shed     int64          `json:"shed"`
	Acked    int64          `json:"acked"`
	HotAcked int64          `json:"hot_acked"`
	Failed   map[int]int64  `json:"failed,omitempty"`
	Errors   map[string]int `json:"errors,omitempty"`
	Latency  []int64        `json:"latency_us_log2"`
	// Intended latency: from the write's scheduled arrival, queueing in the
	// load machine included (no coordinated omission, as wrk2 and YCSB's
	// intended latency). Latency above starts when a worker takes the write.
	Intended []int64 `json:"intended_latency_us_log2,omitempty"`
	Entries  int     `json:"entries,omitempty"`
	InFlight int64   `json:"in_flight"`
	Queued   int     `json:"queued"`
	Workers  int     `json:"workers"`
	// SlowByNode counts, per target node index, acknowledged writes that
	// took 250 ms or more: one index holding them all is one slow node.
	SlowByNode map[int]int64 `json:"slow_by_node,omitempty"`
	// CPU is the cores the load process used in that second, and Cores the
	// machine's: near Cores, the loader is the limit, not the cluster.
	CPU   float64 `json:"cpu_cores"`
	Cores int     `json:"machine_cores"`
	// Readers, when enabled: point reads of acknowledged keys and collection
	// totals compared with what was acknowledged before the read started.
	Reads         int64   `json:"reads,omitempty"`
	ReadFailed    int64   `json:"read_failed,omitempty"`
	ReadMiss      int64   `json:"read_miss,omitempty"`
	ReadOversized int64   `json:"read_oversized,omitempty"`
	ReadLatency   []int64 `json:"read_latency_us_log2,omitempty"`
	Totals        int64   `json:"totals,omitempty"`
	TotalsExact   int64   `json:"totals_exact,omitempty"`
	TotalsDeficit int64   `json:"totals_deficit,omitempty"`
	TotalLatency  []int64 `json:"total_latency_us_log2,omitempty"`
	// Freshness probe: after a probe write is acknowledged, how long until
	// the collection's root total (the summary tree, deep=false) counts it.
	FreshLag      []int64 `json:"fresh_lag_us_log2,omitempty"`
	FreshTimeouts int64   `json:"fresh_timeouts,omitempty"`
}

// recent keeps the last acknowledged keys for readers, and per-collection
// acknowledged counts for the totals check.
type recent struct {
	mu    sync.Mutex
	keys  []key
	next  int
	full  bool
	count map[string]int64
}

func (r *recent) add(k key) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.keys == nil {
		r.keys, r.count = make([]key, 1<<16), map[string]int64{}
	}
	r.keys[r.next] = k
	r.next = (r.next + 1) % len(r.keys)
	r.full = r.full || r.next == 0
	r.count[k.Collection]++
}

func (r *recent) pick(rng *rand.Rand) (key, int64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := r.next
	if r.full {
		n = len(r.keys)
	}
	if n == 0 {
		return key{}, 0, false
	}
	k := r.keys[rng.IntN(n)]
	return k, r.count[k.Collection], true
}

func load(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("load", flag.ExitOnError)
	targets := fs.String("targets", "", "comma-separated node p2p URLs; each write goes to a random one")
	issuer := fs.String("issuer", "", "issuer URL")
	name := fs.String("scenario", "normal", "normal, spike, steps, hot or deep")
	rate := fs.Float64("rate", 100, "offered writes per second (spike: base rate)")
	ramp := fs.Float64("ramp", 0, "when > 0, add this many writes/s every ramp-every (strong scaling)")
	rampEvery := fs.Duration("ramp-every", 30*time.Second, "ramp step")
	duration := fs.Duration("duration", time.Minute, "load duration")
	workers := fs.Int("workers", 128, "concurrent requests at most")
	drainTimeout := fs.Duration("drain-timeout", 2*time.Minute, "maximum time to drain admitted writes after the offered load stops; 0 waits indefinitely")
	collections := fs.Int("collections", 256, "collections for uniform keys")
	spikeStart := fs.Duration("spike-start", time.Minute, "spike scenario: start")
	spikeLength := fs.Duration("spike-length", 5*time.Minute, "spike scenario: length")
	spikeFactor := fs.Float64("spike-factor", 10, "spike scenario: offered rate multiplier inside the window")
	// steps: an elasticity test as others run it (DynamoDB: up to 2x the
	// previous peak is absorbed at once, faster growth is spread over
	// minutes). Uniform keys; the rate is multiplied by step-factor over
	// step-ramp, then held for step-plateau, step-count times.
	stepFactor := fs.Float64("step-factor", 2, "steps scenario: rate multiplier per step")
	stepRamp := fs.Duration("step-ramp", time.Minute, "steps scenario: linear ramp to the next level")
	stepPlateau := fs.Duration("step-plateau", 2*time.Minute, "steps scenario: time held at each level")
	// ramp (RAMP-1): uniform keys, the rate doubles every double-every after
	// ramp-hold; ramp-share of each doubling is linear, the rest one jump.
	// With stop-below the load ends at the knee instead of at -duration.
	doubleEvery := fs.Duration("double-every", time.Minute, "ramp scenario: the rate doubles this often")
	rampShare := fs.Float64("ramp-share", 1, "ramp scenario: share of each doubling done linearly (1 continuous, 0 instant 2x)")
	rampHold := fs.Duration("ramp-hold", 30*time.Second, "ramp scenario: time held at the base rate first")
	rampMax := fs.Float64("ramp-max", 0, "ramp scenario: offered rate never above this; 0 no ceiling")
	stopBelow := fs.Float64("stop-below", 0, "when > 0, stop once fewer than this share of the writes offered over stop-for were acknowledged")
	stopFor := fs.Duration("stop-for", 20*time.Second, "window of the stop-below rule")
	seed := fs.Uint64("seed", 1, "workload seed")
	tag := fs.String("tag", "", "collection prefix for this run, 1-6 identifier characters; default from the clock")
	out := fs.String("out", "", "output directory")
	readers := fs.Int("readers", 0, "concurrent readers while writes run; 0 disables")
	readRate := fs.Float64("read-rate", 0, "total reads per second across readers")
	totalShare := fs.Float64("total-share", 0.2, "share of reads that ask a collection total instead of one key")
	startAt := fs.Int64("start-at", 0, "unix milliseconds to start at, so several load machines start their steps together; 0 starts now")
	idPrefix := fs.String("id-prefix", "", "prefix of every item id, distinct per load machine so their keys never collide")
	stacksAt := fs.Duration("stacks-at", 0, "when > 0, write this process's goroutine stacks to DIR/stacks.txt that long into the run")
	probeEvery := fs.Duration("probe-every", 0, "when > 0, a freshness probe writes one item to its own collection this often and times until the root total counts it")
	routeMode := fs.String("route", "relay", "relay: write through any entry, which relays to the owner; direct: write to the owner learned from earlier answers (X-Indexus-Owner), through any entry while none is known")
	discoverEvery := fs.Duration("discover-every", 0, "when > 0, learn entry points from the nodes' neighbours this often and spread writes over every live one, as a client entering the network anywhere would; 0 writes through -targets only")
	deepTotals := fs.Bool("deep-totals", false, "ask totals with deep=true: an exact scan of every holder instead of the summary tree")
	_ = fs.Parse(args)
	nodes := split(*targets)
	fmt.Fprintf(os.Stderr, "targets (slow_by_node index order): %s\n", strings.Join(nodes, " "))
	if len(nodes) == 0 || *issuer == "" || *out == "" {
		return fmt.Errorf("load needs -targets, -issuer and -out")
	}
	if *tag == "" {
		*tag = randomLocation(rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), *seed)), "", 5)
	}
	gen, err := makeScenario(*name, *tag, *collections, *spikeStart, *spikeLength, *duration)
	if err != nil {
		return err
	}
	tok, err := token(strings.TrimRight(*issuer, "/"))
	if err != nil {
		return err
	}
	if err := os.MkdirAll(*out, 0o755); err != nil {
		return err
	}
	pool := newEntries(nodes)
	if *discoverEvery > 0 {
		go pool.discover(ctx, tok, *discoverEvery, *seed)
		defer func() {
			fmt.Fprintf(os.Stderr, "entries learned (slow_by_node index order): %s\n", strings.Join(pool.list(), " "))
		}()
	}
	ackedFile, err := os.Create(filepath.Join(*out, "acked.jsonl"))
	if err != nil {
		return err
	}
	defer ackedFile.Close()
	acked := bufio.NewWriterSize(ackedFile, 1<<20)
	defer acked.Flush()
	report, err := os.Create(filepath.Join(*out, "load.jsonl"))
	if err != nil {
		return err
	}
	defer report.Close()

	type job struct {
		k   key
		hot bool
		due time.Time // scheduled arrival
	}
	jobs := make(chan job, *workers*4)
	var (
		offered, shed, ackedN, hotAcked, inFlight, exhausted atomic.Int64
		latency, intended                                    histogram
		mu                                                   sync.Mutex
		failed                                               = map[int]int64{}
		errs                                                 = map[string]int{}
		seen                                                 recent
		reads, readFailed, readMiss, readOver                atomic.Int64
		totals, totalsExact, totalsDeficit                   atomic.Int64
		readLatency, totalLatency                            histogram
		freshLag                                             histogram
		freshTimeouts                                        atomic.Int64
	)
	slow := make([]atomic.Int64, maxEntries)
	fail := func(status int, err error) {
		mu.Lock()
		defer mu.Unlock()
		if err != nil {
			msg := err.Error()
			if len(msg) > 80 {
				msg = msg[:80]
			}
			errs[msg]++
		} else {
			failed[status]++
		}
	}
	// route=direct: owners learned from relayed writes (routes.go).
	direct, learned := *routeMode == "direct", &routes{}
	if *routeMode != "relay" && !direct {
		return fmt.Errorf("-route %q: relay or direct", *routeMode)
	}
	requestCtx, cancelRequests := context.WithCancel(ctx)
	defer cancelRequests()
	var wg sync.WaitGroup
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(*seed, uint64(w)+1000))
			for j := range jobs {
				if requestCtx.Err() != nil {
					exhausted.Add(1)
					return
				}
				inFlight.Add(1)
				body, _ := json.Marshal(map[string]any{
					"item": map[string]any{"request_id": "exp-" + j.k.Collection + "-" + j.k.ID, "collection": j.k.Collection, "location": j.k.Location, "id": j.k.ID, "metrics": []float64{1}},
					"root": "@",
				})
				pick, target := pool.pick(rng)
				if direct {
					if id, err := indexus.ZoneID(j.k.Collection, j.k.Location); err == nil {
						if owner, known := learned.owner(id); known {
							if i := pool.index(owner); i >= 0 {
								pick, target = i, owner
							}
						}
					}
				}
				started := time.Now()
				ok := false
				// A refusal during a handoff is retried with the same request
				// id, so a retry never writes twice.
				for attempt := 0; attempt < 5 && !ok && requestCtx.Err() == nil; attempt++ {
					req, _ := http.NewRequestWithContext(requestCtx, http.MethodPost, target+"/item", bytes.NewReader(body))
					req.Header.Set("Content-Type", "application/json")
					req.Header.Set("Authorization", "Bearer "+tok)
					res, err := client.Do(req)
					if err != nil {
						fail(0, err)
						pool.down(pick)
						learned.forget(target)
						time.Sleep(200 * time.Millisecond)
						pick, target = pool.pick(rng)
						continue
					}
					_, _ = io.Copy(io.Discard, res.Body)
					res.Body.Close()
					if res.StatusCode == http.StatusCreated {
						if direct {
							learned.learn(res.Header.Get("X-Indexus-Owner"), res.Header.Get("X-Indexus-Owner-Cell"))
							owner := res.Header.Get("X-Indexus-Owner")
							if owner == "" {
								owner = target
							} // locally applied ACK
							if id, e := indexus.ZoneID(j.k.Collection, j.k.Location); e == nil {
								learned.learnZone(id, owner)
							}
						}
						ok = true
						break
					}
					fail(res.StatusCode, nil)
					if res.StatusCode != http.StatusServiceUnavailable && res.StatusCode != http.StatusTooManyRequests {
						break
					}
					time.Sleep(time.Duration(100*(attempt+1)) * time.Millisecond)
				}
				inFlight.Add(-1)
				if !ok {
					exhausted.Add(1)
				}
				if ok {
					took := time.Since(started)
					latency.observe(took)
					intended.observe(time.Since(j.due))
					if took >= 250*time.Millisecond {
						slow[pick].Add(1)
					}
					ackedN.Add(1)
					if j.hot {
						hotAcked.Add(1)
					}
					seen.add(j.k)
					line, _ := json.Marshal(j.k)
					mu.Lock()
					acked.Write(line)
					acked.WriteByte('\n')
					mu.Unlock()
				}
			}
		}(w)
	}

	readCtx, stopReads := context.WithCancel(ctx)
	var readerGroup sync.WaitGroup
	if *probeEvery > 0 {
		// One probe at a time, in a collection only this loader writes, so
		// the expected total is exact: n acknowledged probe writes.
		probe := fmt.Sprintf("%sp%0*d", *tag, 15-len(*tag), *seed%1_000_000_000)
		readerGroup.Add(1)
		go func() {
			defer readerGroup.Done()
			rng := rand.New(rand.NewPCG(*seed, 9000))
			var n int64
			tick := time.NewTicker(*probeEvery)
			defer tick.Stop()
			for {
				select {
				case <-readCtx.Done():
					return
				case <-tick.C:
				}
				k := key{Collection: probe, Location: randomLocation(rng, "", 16), ID: fmt.Sprint("p", n)}
				body, _ := json.Marshal(map[string]any{
					"item": map[string]any{"request_id": "exp-" + k.Collection + "-" + k.ID, "collection": k.Collection, "location": k.Location, "id": k.ID, "metrics": []float64{1}},
					"root": "@",
				})
				req, _ := http.NewRequest(http.MethodPost, pool.url(rng)+"/item", bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", "Bearer "+tok)
				res, err := client.Do(req)
				if err != nil {
					continue
				}
				_, _ = io.Copy(io.Discard, res.Body)
				res.Body.Close()
				if res.StatusCode != http.StatusCreated {
					continue
				}
				n++
				line, _ := json.Marshal(k)
				mu.Lock()
				acked.Write(line)
				acked.WriteByte('\n')
				mu.Unlock()
				ackedAt := time.Now()
				for {
					if count, err := collectionTotal(pool.url(rng), tok, probe, false); err == nil && count >= n {
						freshLag.observe(time.Since(ackedAt))
						break
					}
					if time.Since(ackedAt) > 30*time.Second || readCtx.Err() != nil {
						freshTimeouts.Add(1)
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
		}()
	}
	if *readers > 0 && *readRate > 0 {
		pace := time.Duration(float64(time.Second) * float64(*readers) / *readRate)
		for r := 0; r < *readers; r++ {
			readerGroup.Add(1)
			go func(r int) {
				defer readerGroup.Done()
				rng := rand.New(rand.NewPCG(*seed, uint64(r)+5000))
				tick := time.NewTicker(pace)
				defer tick.Stop()
				for {
					select {
					case <-readCtx.Done():
						return
					case <-tick.C:
					}
					k, acked, ok := seen.pick(rng)
					if !ok {
						continue
					}
					node := pool.url(rng)
					started := time.Now()
					// An unreachable target (an empty slot of an elastic pool, a
					// node rebooting) is not a read failure: try another one.
					for attempt := 0; attempt < 4; attempt++ {
						conn, err := client.Head(node + "/ping")
						if err == nil {
							conn.Body.Close()
							break
						}
						node = pool.url(rng)
					}
					if rng.Float64() < *totalShare {
						count, err := collectionTotal(node, tok, k.Collection, *deepTotals)
						if err != nil {
							readFailed.Add(1)
							continue
						}
						totals.Add(1)
						totalLatency.observe(time.Since(started))
						if count >= acked {
							totalsExact.Add(1)
						} else {
							totalsDeficit.Add(acked - count)
						}
						continue
					}
					found, status, err := readKey(node, tok, k)
					reads.Add(1)
					switch {
					case status == http.StatusRequestEntityTooLarge:
						readOver.Add(1)
					case err != nil:
						readFailed.Add(1)
					case !found:
						readMiss.Add(1)
					default:
						readLatency.observe(time.Since(started))
					}
				}
			}(r)
		}
	}

	// Several load machines share one schedule: each waits for the agreed
	// instant, so their offered rates add up step by step (LOAD-SYNC).
	if *startAt > 0 {
		time.Sleep(time.Until(time.UnixMilli(*startAt)))
	}
	// Open-loop arrivals: the schedule does not wait for answers, so overload
	// shows as shed arrivals and growing latency, not as a slower client.
	start := time.Now()
	if *stacksAt > 0 {
		time.AfterFunc(*stacksAt, func() {
			if f, err := os.Create(filepath.Join(*out, "stacks.txt")); err == nil {
				_ = pprof.Lookup("goroutine").WriteTo(f, 1)
				f.Close()
			}
		})
	}
	rng := rand.New(rand.NewPCG(*seed, 7))
	var i int64
	var due float64
	lastArrivalTick := start
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	nextReport := start.Add(time.Second)
	var last struct {
		offered, shed, acked, hot int64
		cpu                       float64
	}
	current := *rate
	stop := &knee{below: *stopBelow, window: int(*stopFor / time.Second)}
	enc := json.NewEncoder(report)
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case now := <-tick.C:
			t := now.Sub(start)
			finished := t >= *duration
			if finished {
				t = *duration
				now = start.Add(t)
			}
			current = *rate
			if *ramp > 0 {
				current += *ramp * float64(int(t / *rampEvery))
			}
			if *name == "spike" && t >= *spikeStart && t < *spikeStart+*spikeLength {
				current *= *spikeFactor
			}
			if *name == "steps" {
				current *= stepLevel(t, *stepFactor, *stepRamp, *stepPlateau)
			}
			if *name == "ramp" {
				current *= rampLevel(t, *doubleEvery, *rampHold, *rampShare)
				if *rampMax > 0 {
					current = min(current, *rampMax)
				}
			}
			due += current * now.Sub(lastArrivalTick).Seconds()
			lastArrivalTick = now
			for ; due >= 1; due-- {
				k, hot := gen(rng, i, t)
				k.ID = *idPrefix + k.ID
				i++
				offered.Add(1)
				select {
				case jobs <- job{k, hot, now.Add(-time.Duration((due - 1) / current * float64(time.Second)))}:
				default:
					shed.Add(1)
				}
			}
			if finished {
				break loop
			}
			if now.After(nextReport) {
				nextReport = nextReport.Add(time.Second)
				mu.Lock()
				f, e := failed, errs
				failed, errs = map[int]int64{}, map[string]int{}
				mu.Unlock()
				o, s, a, h := offered.Load(), shed.Load(), ackedN.Load(), hotAcked.Load()
				cpu := processCPU()
				line := second{CPU: cpu - last.cpu, Cores: runtime.NumCPU(), T: t.Seconds(), Rate: current, Offered: o - last.offered, Shed: s - last.shed, Acked: a - last.acked, HotAcked: h - last.hot, Failed: f, Errors: e, Latency: latency.drain(), Intended: intended.drain(), InFlight: inFlight.Load(), Queued: len(jobs), Workers: *workers,
					Reads: reads.Swap(0), ReadFailed: readFailed.Swap(0), ReadMiss: readMiss.Swap(0), ReadOversized: readOver.Swap(0), ReadLatency: readLatency.drain(),
					Totals: totals.Swap(0), TotalsExact: totalsExact.Swap(0), TotalsDeficit: totalsDeficit.Swap(0), TotalLatency: totalLatency.drain(),
					FreshLag: freshLag.drain(), FreshTimeouts: freshTimeouts.Swap(0), Entries: pool.count()}
				for i := range slow {
					if v := slow[i].Swap(0); v > 0 {
						if line.SlowByNode == nil {
							line.SlowByNode = map[int]int64{}
						}
						line.SlowByNode[i] = v
					}
				}
				_ = enc.Encode(line)
				last.offered, last.shed, last.acked, last.hot, last.cpu = o, s, a, h, cpu
				if stop.add(line.Offered, line.Acked) {
					fmt.Fprintf(os.Stderr, "knee: fewer than %.0f%% of the writes offered over %s acknowledged at %.0f/s, stopping at t=%.0fs\n", 100**stopBelow, *stopFor, current, t.Seconds())
					_ = os.WriteFile(filepath.Join(*out, "knee.json"), fmt.Appendf(nil, `{"t":%.1f,"offered_rate":%.0f,"stop_below":%g,"stop_for_s":%.0f}`+"\n", t.Seconds(), current, *stopBelow, stopFor.Seconds()), 0o644)
					break loop
				}
				fmt.Fprintf(os.Stderr, "t=%4.0fs rate=%6.0f acked/s=%6d shed/s=%5d inflight=%4d cpu=%.1f/%d reads/s=%5d miss=%d totals/s=%d exact=%d\n", t.Seconds(), current, line.Acked, line.Shed, line.InFlight, line.CPU, line.Cores, line.Reads, line.ReadMiss, line.Totals, line.TotalsExact)
			}
		}
	}
	stopReads()
	readerGroup.Wait()
	close(jobs)
	drained := drainWorkers(&wg, cancelRequests, *drainTimeout)
	summary, _ := json.Marshal(map[string]any{"offered": offered.Load(), "acked": ackedN.Load(), "shed": shed.Load(), "exhausted": exhausted.Load(), "queued_unfinished": len(jobs), "drain_completed": drained})
	if err := os.WriteFile(filepath.Join(*out, "load-summary.json"), append(summary, '\n'), 0o644); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "offered=%d acked=%d shed=%d in %s\n", offered.Load(), ackedN.Load(), shed.Load(), time.Since(start).Round(time.Second))
	return nil
}

// drainWorkers bounds the harness wait; cancellation affects client requests,
// never reopens a durable fence or changes a record already committed by a node.
func drainWorkers(wg *sync.WaitGroup, cancel context.CancelFunc, limit time.Duration) bool {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	if limit <= 0 {
		<-done
		return true
	}
	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		cancel()
		<-done
		return false
	}
}

// ---------------------------------------------------------------- observe

func observe(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("observe", flag.ExitOnError)
	monitors := fs.String("monitors", "", "comma-separated monitoring URLs")
	every := fs.Duration("every", 2*time.Second, "sample period")
	duration := fs.Duration("duration", 10*time.Minute, "observation length")
	out := fs.String("out", "", "output directory")
	monitorsFile := fs.String("monitors-file", "", "file of monitoring URLs, one per line or comma-separated, read again at every sample: machines started during the run are observed too")
	_ = fs.Parse(args)
	nodes := split(*monitors)
	if len(nodes) == 0 && *monitorsFile == "" || *out == "" {
		return fmt.Errorf("observe needs -monitors or -monitors-file, and -out")
	}
	if err := os.MkdirAll(*out, 0o755); err != nil {
		return err
	}
	file, err := os.OpenFile(filepath.Join(*out, "metrics.jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer file.Close()
	var mu sync.Mutex
	start := time.Now()
	tick := time.NewTicker(*every)
	defer tick.Stop()
	// Each node is sampled on its own: a node that does not answer is not
	// asked again until it does, and the others go on (2026-11-20: rounds
	// that waited for every node made one stalled node look like 32). took_ms
	// is how long /metrics took; past stallAfter the node's goroutine stacks
	// are saved once per stall (stacks/<node>-<t>.txt), naming what it waits on.
	const stallAfter = 2 * time.Second
	busy := map[string]bool{}
	stacks := filepath.Join(*out, "stacks")
	lastStacks := map[string]time.Time{}
	sample := func(node string) {
		at := time.Now()
		done := make(chan struct{})
		go func() {
			select {
			case <-done:
			case <-time.After(stallAfter):
				saveNodeStacks(stacks, node, at.Sub(start))
			}
		}()
		line := map[string]any{"monitor": node, "wall": time.Now().Unix()}
		res, err := client.Get(node + "/metrics")
		close(done)
		line["t"] = time.Since(start).Seconds()
		line["took_ms"] = time.Since(at).Milliseconds()
		if err != nil {
			line["error"] = err.Error()
		} else {
			var body map[string]any
			if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
				line["error"] = err.Error()
			}
			res.Body.Close()
			line["metrics"] = body
			// A transfer can stall while /metrics itself stays fast. Capture
			// stacks for an old operation too, at most once a minute/node.
			handoffs, _ := body["handoffs"].(map[string]any)
			open, _ := handoffs["open"].(map[string]any)
			oldest, _ := open["oldest_seconds"].(float64)
			mu.Lock()
			capture := oldest >= 30 && time.Since(lastStacks[node]) >= time.Minute
			if capture {
				lastStacks[node] = time.Now()
			}
			mu.Unlock()
			if capture {
				go saveNodeStacks(stacks, node, at.Sub(start))
			}
		}
		raw, _ := json.Marshal(line)
		mu.Lock()
		file.Write(append(raw, '\n'))
		busy[node] = false
		mu.Unlock()
	}
	for {
		if *monitorsFile != "" {
			if raw, err := os.ReadFile(*monitorsFile); err == nil {
				if listed := split(strings.ReplaceAll(string(raw), "\n", ",")); len(listed) > 0 {
					nodes = listed
				}
			}
		}
		for _, node := range nodes {
			mu.Lock()
			skip := busy[node]
			busy[node] = true
			mu.Unlock()
			if !skip {
				go sample(node)
			}
		}
		if time.Since(start) >= *duration {
			time.Sleep(stallAfter) // the last samples land
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

// saveNodeStacks writes the goroutine stacks of the node behind a
// monitoring URL (INDEXUS_DEBUG_STACKS=1, set by the agent).
func saveNodeStacks(dir, node string, at time.Duration) {
	quick := &http.Client{Timeout: 20 * time.Second, Transport: client.Transport}
	res, err := quick.Get(node + "/debug/stacks")
	if err != nil {
		return
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, 8<<20))
	if err != nil {
		return
	}
	_ = os.MkdirAll(dir, 0o755)
	name := strings.NewReplacer("https://", "", "http://", "", ":", "_", "/", "_").Replace(node)
	_ = os.WriteFile(filepath.Join(dir, fmt.Sprintf("%s-%04.0f.txt", name, at.Seconds())), body, 0o644)
}

// ---------------------------------------------------------------- audit

type auditReport struct {
	Acked         int   `json:"acked_keys"`
	Checked       int   `json:"checked_keys"`
	Missing       int   `json:"missing"`
	MissingSample []key `json:"missing_sample,omitempty"`
	ReadErrors    int   `json:"read_errors"`
	// ReadErrorSample: the first errors, to tell a timeout from a refusal.
	ReadErrorSample []string `json:"read_error_sample,omitempty"`
	Oversized       int      `json:"oversized_locations"`
	ItemsMatch      bool     `json:"items_match_acked"`
	// Exact per-collection counts (deep reads) against acknowledged keys.
	Collections     int                 `json:"collections_checked"`
	CountMismatches map[string][2]int64 `json:"count_mismatches,omitempty"`
	// For the mismatched collections only: acknowledged keys read back one by
	// one through every node, and those found on none (lost writes).
	MismatchChecked    int      `json:"mismatch_keys_checked,omitempty"`
	MismatchLost       int      `json:"mismatch_keys_lost,omitempty"`
	MismatchLostSample []key    `json:"mismatch_lost_sample,omitempty"`
	Zones              int      `json:"zones"`
	DoubleOwned        int      `json:"double_owned_zones"`
	DoubleSample       []string `json:"double_owned_sample,omitempty"`
	// Ownership asked again while transfers were open, and the open
	// handoffs and frozen transfers at the last ask.
	OwnershipRetries  int            `json:"ownership_retries"`
	MovingAtOwnership int            `json:"moving_at_ownership"`
	ItemsHeld         int64          `json:"items_held"`
	Baseline          int64          `json:"items_before_run"`
	NodesAnswering    int            `json:"nodes_answering"`
	NodesGone         int            `json:"nodes_gone"`
	PerNodeItems      map[string]int `json:"per_node_items"`
	Pass              bool           `json:"pass"`
}

func audit(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("audit", flag.ExitOnError)
	targets := fs.String("targets", "", "comma-separated node p2p URLs")
	monitors := fs.String("monitors", "", "comma-separated monitoring URLs")
	issuer := fs.String("issuer", "", "issuer URL")
	sample := fs.Int("sample", 20000, "acknowledged keys to read back; 0 reads all")
	baseline := fs.Int64("baseline", 0, "items the network held before this run's writes")
	out := fs.String("out", "", "directory holding acked.jsonl; audit.json is written there")
	settle := fs.Duration("settle", 5*time.Minute, "how long to ask ownership again while transfers are open")
	_ = fs.Parse(args)
	nodes, mons := split(*targets), split(*monitors)
	if len(nodes) == 0 || len(mons) == 0 || *issuer == "" || *out == "" {
		return fmt.Errorf("audit needs -targets, -monitors, -issuer and -out")
	}
	// Slot pools list empty slots too: audit the nodes that are up.
	nodes, mons = live(nodes, "/join-hint"), live(mons, "/health")
	if len(nodes) == 0 || len(mons) == 0 {
		return fmt.Errorf("no node answers")
	}
	tok, err := token(strings.TrimRight(*issuer, "/"))
	if err != nil {
		return err
	}
	var keys []key
	if f, err := os.Open(filepath.Join(*out, "acked.jsonl")); err == nil {
		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			var k key
			if json.Unmarshal(scanner.Bytes(), &k) == nil {
				keys = append(keys, k)
			}
		}
		f.Close()
	}
	report := auditReport{Acked: len(keys), PerNodeItems: map[string]int{}}
	ackedBy := map[string]int64{}
	byCollection := map[string][]key{}
	for _, k := range keys {
		ackedBy[k.Collection]++
		byCollection[k.Collection] = append(byCollection[k.Collection], k)
	}
	rng := rand.New(rand.NewPCG(9, 9))
	rng.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	if *sample > 0 && len(keys) > *sample {
		keys = keys[:*sample]
	}
	report.Checked = len(keys)
	// Every acknowledged key must be readable through any node.
	var mu sync.Mutex
	work := make(chan key)
	var wg sync.WaitGroup
	for w := 0; w < 32; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for k := range work {
				// A node that left (a retired vnode exits after its grace) refuses
				// connections: the key is read through the next one.
				start := w + len(k.ID)
				found, err := readBack(nodes[start%len(nodes)], tok, k)
				for j := 1; j < len(nodes) && err != nil && strings.Contains(err.Error(), "connection refused"); j++ {
					found, err = readBack(nodes[(start+j)%len(nodes)], tok, k)
				}
				mu.Lock()
				switch {
				case errors.Is(err, errOversized):
					// One location above the read budget: not readable key by key,
					// covered by the held-items total instead.
					report.Oversized++
				case err != nil:
					report.ReadErrors++
					if len(report.ReadErrorSample) < 5 {
						report.ReadErrorSample = append(report.ReadErrorSample, err.Error())
					}
				case !found:
					report.Missing++
					if len(report.MissingSample) < 20 {
						report.MissingSample = append(report.MissingSample, k)
					}
				}
				mu.Unlock()
			}
		}(w)
	}
	// Progress every 5 s: a cut audit still says how far it got and how
	// fast the reads were going.
	started, sent := time.Now(), 0
	next := started.Add(5 * time.Second)
	for _, k := range keys {
		work <- k
		if sent++; time.Now().After(next) {
			mu.Lock()
			fmt.Fprintf(os.Stderr, "audit %s: %d/%d sent, missing %d, read errors %d\n", time.Since(started).Round(time.Second), sent, len(keys), report.Missing, report.ReadErrors)
			mu.Unlock()
			next = next.Add(5 * time.Second)
		}
	}
	close(work)
	wg.Wait()
	fmt.Fprintf(os.Stderr, "audit reads done in %s, %d attempts repeated after a 503\n", time.Since(started).Round(time.Second), readsWaited.Load())
	for _, e := range report.ReadErrorSample {
		fmt.Fprintln(os.Stderr, "audit read error:", e)
	}
	// No zone may be writable on two nodes. /ownership lists what each disk
	// holds, which includes both sides of a transfer until the source drops
	// its zones, and the nodes are asked one after the other: a zone seen
	// twice while a transfer is open is asked again once the cluster is
	// quiet (2026-11-19: 2 560 zones of one rebalance, still open). A zone
	// held twice in a quiet cluster is a failure.
	snapshot := func() map[string][]string {
		type nodeOwn struct {
			m     string
			own   map[string]map[string]any
			items int64
			ok    bool
			gone  bool
		}
		results := make([]nodeOwn, len(mons))
		sem := make(chan struct{}, 8)
		var owg sync.WaitGroup
		for i, m := range mons {
			owg.Add(1)
			go func(idx int, mon string) {
				defer owg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				var own map[string]map[string]any
				asked := time.Now()
				res, err := client.Get(mon + "/ownership")
				fmt.Fprintf(os.Stderr, "audit ownership %s: %s %v\n", mon, time.Since(asked).Round(time.Millisecond), err)
				if err != nil {
					if strings.Contains(err.Error(), "connection refused") {
						results[idx] = nodeOwn{m: mon, gone: true}
					}
					return
				}
				err = json.NewDecoder(res.Body).Decode(&own)
				res.Body.Close()
				if err != nil {
					return
				}
				var status struct{ Items int64 }
				if res, err := client.Get(mon + "/status"); err == nil {
					_ = json.NewDecoder(res.Body).Decode(&status)
					res.Body.Close()
				}
				results[idx] = nodeOwn{m: mon, own: own, items: status.Items, ok: true}
			}(i, m)
		}
		owg.Wait()
		owners := map[string][]string{}
		report.NodesAnswering, report.NodesGone, report.ItemsHeld = 0, 0, 0
		for _, r := range results {
			if r.gone {
				report.NodesGone++
				continue
			}
			if !r.ok {
				continue
			}
			report.NodesAnswering++
			for collection, locations := range r.own {
				for location := range locations {
					z := collection + "/" + location
					owners[z] = append(owners[z], r.m)
				}
			}
			report.ItemsHeld += r.items
			report.PerNodeItems[r.m] = int(r.items)
		}
		return owners
	}
	doubles := func(owners map[string][]string) []string {
		var zones []string
		for z, o := range owners {
			if len(o) > 1 {
				zones = append(zones, z)
			}
		}
		return zones
	}
	owners := snapshot()
	zones := doubles(owners)
	for deadline := time.Now().Add(*settle); len(zones) > 0 && time.Now().Before(deadline); {
		moving := transfersOpen(mons)
		report.MovingAtOwnership = moving
		if moving == 0 && report.OwnershipRetries > 0 {
			break // asked again in a quiet cluster: these are real
		}
		time.Sleep(10 * time.Second)
		report.OwnershipRetries++
		owners = snapshot()
		zones = doubles(owners)
	}
	report.Zones = len(owners)
	report.DoubleOwned = len(zones)
	sort.Strings(zones)
	if len(zones) > 20 {
		zones = zones[:20]
	}
	report.DoubleSample = zones
	report.Baseline = *baseline
	// /status items is an advisory background count; the exact check is per
	// collection, through a deep read over every holder (bounded concurrency so
	// 250+ collections finish well inside the audit budget).
	type totalJob struct {
		idx        int
		collection string
		want       int64
	}
	totalJobs := make(chan totalJob, len(ackedBy))
	totalIdx := 0
	for collection, want := range ackedBy {
		totalJobs <- totalJob{idx: totalIdx, collection: collection, want: want}
		totalIdx++
	}
	close(totalJobs)
	totalsStarted := time.Now()
	var totalWG sync.WaitGroup
	for w := 0; w < 8; w++ {
		totalWG.Add(1)
		go func() {
			defer totalWG.Done()
			for job := range totalJobs {
				got, err := collectionTotal(nodes[job.idx%len(nodes)], tok, job.collection, true)
				mu.Lock()
				report.Collections++
				if err != nil || got != job.want {
					if err != nil {
						fmt.Fprintf(os.Stderr, "audit total %s: %v\n", job.collection, err)
					}
					if report.CountMismatches == nil {
						report.CountMismatches = map[string][2]int64{}
					}
					report.CountMismatches[job.collection] = [2]int64{job.want, got}
				}
				mu.Unlock()
			}
		}()
	}
	totalWG.Wait()
	fmt.Fprintf(os.Stderr, "audit totals done: %d collections in %s, mismatches %d\n", report.Collections, time.Since(totalsStarted).Round(time.Millisecond), len(report.CountMismatches))
	// A collection whose exact total differs from what was acknowledged has
	// every one of its acknowledged keys read back, through every node in turn:
	// a key nowhere readable is a lost write; all readable means the total read
	// is what is wrong (AUDIT-2).
	for collection := range report.CountMismatches {
		for i, k := range byCollection[collection] {
			found := false
			for j := range nodes {
				if ok, err := readBack(nodes[(i+j)%len(nodes)], tok, k); err == nil && ok {
					found = true
					break
				}
			}
			if !found {
				report.MismatchLost++
				if len(report.MismatchLostSample) < 20 {
					report.MismatchLostSample = append(report.MismatchLostSample, k)
				}
			}
			report.MismatchChecked++
		}
	}
	report.ItemsMatch = len(report.CountMismatches) == 0
	report.Pass = report.Acked > 0 && report.Missing == 0 && report.DoubleOwned == 0 && report.ReadErrors == 0 && report.NodesAnswering+report.NodesGone == len(mons) && report.ItemsMatch
	raw, _ := json.MarshalIndent(report, "", "  ")
	if err := os.WriteFile(filepath.Join(*out, "audit.json"), raw, 0o644); err != nil {
		return err
	}
	fmt.Println(string(raw))
	if !report.Pass {
		return fmt.Errorf("audit failed")
	}
	return nil
}

// readKey reads one acknowledged key once and returns the HTTP status.
func readKey(node, tok string, k key) (bool, int, error) {
	req, _ := http.NewRequest(http.MethodGet, node+"/records?limit=1000&collection="+k.Collection+"&location="+k.Location, nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	res, err := client.Do(req)
	if err != nil {
		return false, 0, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, res.Body)
		return false, res.StatusCode, fmt.Errorf("status %d", res.StatusCode)
	}
	var body struct {
		Records []struct {
			ID       string `json:"id"`
			Location string `json:"location"`
		}
	}
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		return false, res.StatusCode, err
	}
	for _, r := range body.Records {
		if r.ID == k.ID && r.Location == k.Location {
			return true, res.StatusCode, nil
		}
	}
	return false, res.StatusCode, nil
}

// collectionTotal sums a collection's root: the network's answer to "how many
// rows does this collection hold". deep=false reads the summary tree; the API
// default, deep=true, scans every holder's rows of the collection.
func collectionTotal(node, tok, collection string, deep bool) (int64, error) {
	// deep with refresh is the exact total: without refresh the owner of the
	// collection's root answers from its summary, which lags the last writes
	// by up to one summary tick (docs/protocol/query.md).
	req, _ := http.NewRequest(http.MethodGet, fmt.Sprintf("%s/set?location=@&collection=%s&deep=%t&refresh=%t", node, collection, deep, deep), nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	res, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, res.Body)
		return 0, fmt.Errorf("status %d", res.StatusCode)
	}
	var body struct {
		Set map[string]struct {
			Count int64 `json:"count"`
		} `json:"set"`
	}
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		return 0, err
	}
	var total int64
	for _, child := range body.Set {
		total += child.Count
	}
	return total, nil
}

var errOversized = errors.New("location above the read budget")

// readBack reads one key back. 503 is a node saying "not now" (a fold or a
// handoff holds a zone frozen for a few seconds): a client waits and asks
// again, so the audit does too, for up to readBackPatience, and counts it.
func readBack(node, tok string, k key) (bool, error) {
	last := ""
	deadline := time.Now().Add(readBackPatience)
	for attempt := 0; attempt < 3 || time.Now().Before(deadline) && strings.Contains(last, "status 503"); attempt++ {
		if attempt > 0 && strings.Contains(last, "status 503") {
			readsWaited.Add(1)
		}
		req, _ := http.NewRequest(http.MethodGet, node+"/records?limit=1000&collection="+k.Collection+"&location="+k.Location, nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		res, err := client.Do(req)
		if err != nil {
			last = err.Error()
			time.Sleep(200 * time.Millisecond)
			continue
		}
		var body struct {
			Records []struct {
				ID       string `json:"id"`
				Location string `json:"location"`
			}
			Error string `json:"error"`
		}
		err = json.NewDecoder(res.Body).Decode(&body)
		res.Body.Close()
		if res.StatusCode == http.StatusRequestEntityTooLarge {
			return false, errOversized
		}
		if res.StatusCode != http.StatusOK || err != nil {
			last = fmt.Sprintf("%s: status %d %s %v", node, res.StatusCode, body.Error, err)
			time.Sleep(200 * time.Millisecond)
			continue
		}
		for _, r := range body.Records {
			if r.ID == k.ID && r.Location == k.Location {
				return true, nil
			}
		}
		return false, nil
	}
	return false, fmt.Errorf("unreadable: %s", last)
}

const readBackPatience = 15 * time.Second

// readsWaited counts the read attempts repeated after a 503.
var readsWaited atomic.Int64

// live keeps the URLs that answer path at all (any HTTP status).
func live(urls []string, path string) []string {
	quick := &http.Client{Timeout: 2 * time.Second}
	var out []string
	for _, u := range urls {
		if res, err := quick.Get(u + path); err == nil {
			res.Body.Close()
			out = append(out, u)
		}
	}
	return out
}

// processCPU is this process's user+system CPU seconds so far.
func processCPU() float64 {
	var u syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &u) != nil {
		return 0
	}
	return float64(u.Utime.Sec+u.Stime.Sec) + float64(u.Utime.Usec+u.Stime.Usec)/1e6
}

// transfersOpen counts the open handoffs and frozen transfers of the nodes.
func transfersOpen(mons []string) int {
	n := 0
	for _, m := range mons {
		res, err := client.Get(m + "/metrics")
		if err != nil {
			continue
		}
		var metrics struct {
			Handoffs struct {
				Open struct{ Count int } `json:"open"`
			} `json:"handoffs"`
			Frozen []string `json:"frozen_transfers"`
		}
		_ = json.NewDecoder(res.Body).Decode(&metrics)
		res.Body.Close()
		n += metrics.Handoffs.Open.Count + len(metrics.Frozen)
	}
	return n
}
