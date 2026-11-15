package main

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// dash serves a small control room for a running experiment (DASH-1): it polls
// every node's /metrics through the agents, keeps 30 minutes of history, and
// lets the operator build a cluster, add or crash vnodes and drive the load.
// Everything is read from counters the nodes already keep; nothing is added
// to the write path. Bind it to localhost: its controls are not authenticated.

//go:embed dash.html
var dashPage []byte

type dashHandoff struct {
	Op       string  `json:"op"`
	Target   string  `json:"target"`
	Seconds  float64 `json:"seconds"`
	Attempts int     `json:"attempts"`
}

type dashNode struct {
	Agent    string        `json:"agent"`
	Slot     int           `json:"slot"`
	Alive    bool          `json:"alive"`
	Up       bool          `json:"up"`
	P2P      string        `json:"p2p"`
	Name     string        `json:"name"`
	ID       string        `json:"id"`
	Items    int64         `json:"items"`
	Zones    int64         `json:"zones"`
	KBytes   int64         `json:"knowledge_bytes"`
	Version  string        `json:"version"`
	Given    int64         `json:"given"`
	Taken    int64         `json:"taken"`
	Open     []dashHandoff `json:"open"`
	AckRate  float64       `json:"ack_rate"`
	RecvRate float64       `json:"recv_rate"`
	CPU      float64       `json:"cpu"` // cores used since the previous poll
	HeapMB   float64       `json:"heap_mb"`
	HTTP3    float64       `json:"http3_share"`

	received, acked, refused int64
	cpuSeconds               float64
	latency                  []int64
	h3, tcp                  int64
	at                       time.Time
}

type dashPoint struct {
	T        float64 `json:"t"`
	Offered  float64 `json:"offered"`
	Acked    float64 `json:"acked"`
	Refused  float64 `json:"refused"`
	P50      float64 `json:"p50_ms"`
	P99      float64 `json:"p99_ms"`
	VNodes   int     `json:"vnodes"`
	Machines int     `json:"machines"`
	Open     int     `json:"handoffs"`
	KPerVN   float64 `json:"knowledge_per_vnode"`
	Versions int     `json:"versions"`
}

// dashEvent is one rare event for the page's journal (as Genesis's event log):
// a vnode up or down, a handoff starting or ending, a control.
type dashEvent struct {
	T    float64 `json:"t"`
	Kind string  `json:"kind"`
	Text string  `json:"text"`
}

type dashLoad struct {
	Running  bool      `json:"running"`
	Rate     float64   `json:"rate"`
	Scenario string    `json:"scenario"`
	Started  time.Time `json:"started"`
	Dir      string    `json:"dir"`
	cmd      *exec.Cmd
}

type dashboard struct {
	agents []string
	issuer string
	out    string
	start  time.Time

	mu      sync.Mutex
	nodes   map[string]*dashNode
	history []dashPoint
	load    dashLoad
	action  string // what the last control is doing, for the page
	events  []dashEvent
	opens   map[string]string // open handoff op -> "donor → target", to see ends
}

// event records a journal line; the caller holds mu.
func (d *dashboard) event(kind, text string) {
	d.events = append(d.events, dashEvent{T: time.Since(d.start).Seconds(), Kind: kind, Text: text})
	if len(d.events) > 300 {
		d.events = d.events[len(d.events)-300:]
	}
}

func dash(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("dash", flag.ExitOnError)
	agents := fs.String("agents", "http://127.0.0.1:22100", "comma-separated agent URLs")
	issuer := fs.String("issuer", "http://127.0.0.1:22000", "issuer URL (for the load)")
	listen := fs.String("listen", "127.0.0.1:8090", "dashboard address; keep it on localhost")
	out := fs.String("out", "dash-runs", "directory for the loads started from the page")
	every := fs.Duration("every", 2*time.Second, "poll period")
	_ = fs.Parse(args)
	d := &dashboard{agents: split(*agents), issuer: *issuer, out: *out, start: time.Now(), nodes: map[string]*dashNode{}}
	if len(d.agents) == 0 {
		return errors.New("dash needs -agents")
	}
	go func() {
		for {
			d.poll()
			select {
			case <-ctx.Done():
				return
			case <-time.After(*every):
			}
		}
	}()
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(dashPage)
	})
	mux.HandleFunc("/api/state", d.state)
	mux.HandleFunc("/api/cluster", d.post(func(q map[string]string) error { return d.cluster(atoi(q["n"], 4)) }))
	mux.HandleFunc("/api/spawn", d.post(func(q map[string]string) error { return d.spawn(atoi(q["n"], 1)) }))
	mux.HandleFunc("/api/kill", d.post(func(q map[string]string) error { return d.slotCall(q["agent"], q["slot"], "kill") }))
	mux.HandleFunc("/api/restart", d.post(func(q map[string]string) error { return d.slotCall(q["agent"], q["slot"], "restart") }))
	mux.HandleFunc("/api/load", d.post(func(q map[string]string) error {
		rate, _ := strconv.ParseFloat(q["rate"], 64)
		return d.startLoad(rate, q["scenario"], atoi(q["seconds"], 600), atoi(q["readers"], 0))
	}))
	mux.HandleFunc("/api/load/stop", d.post(func(map[string]string) error { d.stopLoad(); return nil }))
	server := &http.Server{Addr: *listen, Handler: mux}
	go func() { <-ctx.Done(); d.stopLoad(); _ = server.Close() }()
	log.Printf("dash: http://%s (agents %s)", *listen, strings.Join(d.agents, ","))
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func atoi(s string, fallback int) int {
	if v, err := strconv.Atoi(s); err == nil {
		return v
	}
	return fallback
}

// post runs a control in the background and answers at once: joins take
// seconds each and the page polls the action line for progress.
func (d *dashboard) post(fn func(map[string]string) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		q := map[string]string{}
		for k, v := range r.URL.Query() {
			q[k] = v[0]
		}
		go func() {
			if err := fn(q); err != nil {
				d.setAction("error: " + err.Error())
			}
		}()
		w.WriteHeader(http.StatusAccepted)
	}
}

func (d *dashboard) setAction(s string) {
	d.mu.Lock()
	d.action = time.Now().Format("15:04:05") + " " + s
	d.event("control", s)
	d.mu.Unlock()
	log.Printf("dash: %s", s)
}

type agentSlot struct {
	Slot    int    `json:"slot"`
	Alive   *bool  `json:"alive"`
	P2P     string `json:"p2p"`
	Monitor string `json:"monitor"`
}

func agentSlots(agent string) ([]agentSlot, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var slots []agentSlot
	err := getJSON(ctx, strings.TrimRight(agent, "/")+"/slots", &slots)
	return slots, err
}

func (d *dashboard) poll() {
	type job struct {
		agent string
		slot  agentSlot
	}
	var jobs []job
	machines := 0
	for _, a := range d.agents {
		slots, err := agentSlots(a)
		if err != nil {
			continue
		}
		machines++
		for _, s := range slots {
			if s.Alive != nil {
				jobs = append(jobs, job{a, s})
			}
		}
	}
	samples := make([]nodeSample, len(jobs))
	var wg sync.WaitGroup
	for i, j := range jobs {
		if !*j.slot.Alive {
			continue
		}
		wg.Add(1)
		go func() { defer wg.Done(); samples[i] = metricsSample(j.slot.Monitor) }()
	}
	wg.Wait()

	now := time.Now()
	d.mu.Lock()
	defer d.mu.Unlock()
	seen := map[string]bool{}
	opens := map[string]string{}
	var offered, acked, refused float64
	var latency []int64
	versions := map[string]bool{}
	vnodes, open := 0, 0
	var kbytes int64
	for i, j := range jobs {
		key := fmt.Sprintf("%s#%d", j.agent, j.slot.Slot)
		seen[key] = true
		n := d.nodes[key]
		if n == nil {
			n = &dashNode{Agent: j.agent, Slot: j.slot.Slot}
			d.nodes[key] = n
		}
		wasUp := n.Up
		n.Alive, n.P2P, n.Up = *j.slot.Alive, j.slot.P2P, samples[i].Up
		if wasUp && !n.Up {
			d.event("down", fmt.Sprintf("%s (%s #%d) stopped answering", shortName(n.Name), hostOnly(j.agent), j.slot.Slot))
		}
		if !n.Up {
			n.AckRate, n.RecvRate, n.CPU, n.Open = 0, 0, 0, nil
			continue
		}
		x := samples[i]
		m := x.Raw
		vnodes++
		num := func(path ...string) float64 {
			var v any = m
			for _, p := range path {
				o, _ := v.(map[string]any)
				v = o[p]
			}
			f, _ := v.(float64)
			return f
		}
		n.Name, _ = m["name"].(string)
		if !wasUp {
			d.event("up", fmt.Sprintf("%s up on %s #%d", shortName(n.Name), hostOnly(j.agent), j.slot.Slot))
		}
		n.ID, _ = m["id"].(string)
		n.Items, n.Zones = int64(num("storage", "items")), int64(num("storage", "zones"))
		n.KBytes, n.Version = x.KBytes, x.Version
		n.Given, n.Taken = int64(num("handoffs", "given")), int64(num("handoffs", "taken"))
		n.HeapMB = num("process", "heap_alloc_bytes") / (1 << 20)
		n.Open = nil
		if o, ok := obj(obj(m, "handoffs"), "open")["list"]; ok && o != nil {
			list, _ := o.([]any)
			for _, e := range list {
				h, _ := e.(map[string]any)
				op, _ := h["op"].(string)
				target, _ := h["target"].(string)
				secs, _ := h["seconds"].(float64)
				att, _ := h["attempts"].(float64)
				n.Open = append(n.Open, dashHandoff{op, target, secs, int(att)})
			}
		}
		open += len(n.Open)
		for _, h := range n.Open {
			if _, known := opens[h.Op]; !known {
				opens[h.Op] = shortName(n.Name) + " → " + shortName(h.Target)
			}
		}
		kbytes += x.KBytes
		versions[x.Version] = true
		cpu := num("process", "cpu_seconds")
		h3, tcp := int64(num("transport", "http3")), int64(num("transport", "tcp"))
		var hist []int64
		if raw, ok := obj(m, "writes")["latency_us_log2"].([]any); ok {
			for _, v := range raw {
				f, _ := v.(float64)
				hist = append(hist, int64(f))
			}
		}
		if !n.at.IsZero() && x.Received >= n.received {
			dt := now.Sub(n.at).Seconds()
			n.RecvRate = float64(x.Received-n.received) / dt
			n.AckRate = float64(x.Acked-n.acked) / dt
			n.CPU = (cpu - n.cpuSeconds) / dt
			offered += n.RecvRate
			acked += n.AckRate
			refused += float64(x.Refused-n.refused) / dt
			for k := range hist {
				if len(latency) <= k {
					latency = append(latency, 0)
				}
				if k < len(n.latency) {
					latency[k] += hist[k] - n.latency[k]
				} else {
					latency[k] += hist[k]
				}
			}
			if calls := (h3 - n.h3) + (tcp - n.tcp); calls > 0 {
				n.HTTP3 = float64(h3-n.h3) / float64(calls)
			}
		}
		n.received, n.acked, n.refused, n.cpuSeconds, n.latency, n.h3, n.tcp, n.at = x.Received, x.Acked, x.Refused, cpu, hist, h3, tcp, now
	}
	for k := range d.nodes {
		if !seen[k] {
			delete(d.nodes, k)
		}
	}
	if d.opens == nil {
		d.opens = map[string]string{}
	}
	for op, who := range opens {
		if _, was := d.opens[op]; !was {
			d.event("handoff", "start "+who)
		}
	}
	for op, who := range d.opens {
		if _, still := opens[op]; !still {
			d.event("handoff", "end "+who)
		}
	}
	d.opens = opens
	p := dashPoint{T: now.Sub(d.start).Seconds(), Offered: offered, Acked: acked, Refused: refused,
		P50: percentileMS(latency, .5), P99: percentileMS(latency, .99), VNodes: vnodes, Machines: machines, Open: open, Versions: len(versions)}
	if vnodes > 0 {
		p.KPerVN = float64(kbytes) / float64(vnodes) / float64(vnodes)
	}
	d.history = append(d.history, p)
	if len(d.history) > 900 {
		d.history = d.history[len(d.history)-900:]
	}
}

func shortName(s string) string {
	if len(s) > 6 {
		return s[:6]
	}
	if s == "" {
		return "?"
	}
	return s
}

func hostOnly(u string) string {
	u = strings.TrimPrefix(strings.TrimPrefix(u, "http://"), "https://")
	if i := strings.IndexByte(u, ':'); i >= 0 {
		u = u[:i]
	}
	return u
}

func obj(m map[string]any, key string) map[string]any {
	o, _ := m[key].(map[string]any)
	return o
}

// percentileMS reads a log2-microsecond histogram: bucket i holds [2^i, 2^(i+1)).
func percentileMS(hist []int64, p float64) float64 {
	var total int64
	for _, c := range hist {
		total += max(c, 0)
	}
	if total == 0 {
		return 0
	}
	var run int64
	for i, c := range hist {
		run += max(c, 0)
		if float64(run) >= p*float64(total) {
			return math.Pow(2, float64(i+1)) / 1000
		}
	}
	return 0
}

func (d *dashboard) state(w http.ResponseWriter, r *http.Request) {
	since, _ := strconv.ParseFloat(r.URL.Query().Get("since"), 64)
	d.mu.Lock()
	nodes := make([]*dashNode, 0, len(d.nodes))
	for _, n := range d.nodes {
		nodes = append(nodes, n)
	}
	sort.Slice(nodes, func(i, j int) bool {
		if nodes[i].Agent != nodes[j].Agent {
			return nodes[i].Agent < nodes[j].Agent
		}
		return nodes[i].Slot < nodes[j].Slot
	})
	var points []dashPoint
	for _, p := range d.history {
		if p.T > since {
			points = append(points, p)
		}
	}
	var buf bytes.Buffer
	err := json.NewEncoder(&buf).Encode(map[string]any{"nodes": nodes, "history": points, "load": d.load, "action": d.action, "agents": d.agents, "events": d.events})
	d.mu.Unlock()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(buf.Bytes())
}

// controlClient has no overall timeout: a join under load can take minutes,
// and each call sets its own deadline.
var controlClient = &http.Client{Transport: client.Transport}

func agentPost(url string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return err
	}
	res, err := controlClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	if res.StatusCode >= 300 {
		return fmt.Errorf("%s: %s", url, strings.TrimSpace(string(body)))
	}
	return nil
}

// cluster wipes every agent and builds n vnodes: a genesis, then joins one at
// a time, each client ready before the next (JOIN-1 hints see it).
func (d *dashboard) cluster(n int) error {
	d.stopLoad()
	d.setAction(fmt.Sprintf("new cluster of %d vnodes: reset", n))
	for _, a := range d.agents {
		if err := agentPost(strings.TrimRight(a, "/")+"/reset", 30*time.Second); err != nil {
			return err
		}
	}
	d.mu.Lock()
	d.nodes, d.history, d.start, d.events, d.opens = map[string]*dashNode{}, nil, time.Now(), nil, nil
	d.mu.Unlock()
	if err := agentPost(strings.TrimRight(d.agents[0], "/")+"/spawn?genesis=1&compaction=false", 2*time.Minute); err != nil {
		return err
	}
	slots, err := agentSlots(d.agents[0])
	if err != nil || len(slots) == 0 {
		return fmt.Errorf("genesis slot unknown: %v", err)
	}
	return d.join(n-1, slots[0].P2P)
}

func (d *dashboard) spawn(n int) error {
	boot := ""
	for _, a := range d.agents {
		if slots, err := agentSlots(a); err == nil {
			for _, s := range slots {
				if s.Alive != nil && *s.Alive {
					boot = s.P2P
					break
				}
			}
		}
		if boot != "" {
			break
		}
	}
	if boot == "" {
		return errors.New("no live vnode to join: build a cluster first")
	}
	return d.join(n, boot)
}

// join adds n vnodes, each on the agent with the most free slots.
func (d *dashboard) join(n int, boot string) error {
	for i := 1; i <= n; i++ {
		best, free := "", 0
		for _, a := range d.agents {
			slots, err := agentSlots(a)
			if err != nil {
				continue
			}
			f := 0
			for _, s := range slots {
				if s.Alive == nil || !*s.Alive {
					f++
				}
			}
			if f > free {
				best, free = a, f
			}
		}
		if best == "" {
			return fmt.Errorf("no free slot for vnode %d of %d", i, n)
		}
		d.setAction(fmt.Sprintf("joining vnode %d of %d on %s", i, n, best))
		if err := agentPost(strings.TrimRight(best, "/")+"/spawn?wait=ready&compaction=false&bootstrap="+boot, 4*time.Minute); err != nil {
			return err
		}
	}
	d.setAction(fmt.Sprintf("%d vnode(s) joined", n))
	return nil
}

func (d *dashboard) slotCall(agent, slot, what string) error {
	if agent == "" || slot == "" {
		return errors.New("agent and slot required")
	}
	d.setAction(what + " " + agent + " slot " + slot)
	return agentPost(strings.TrimRight(agent, "/")+"/"+what+"?slot="+slot, 2*time.Minute)
}

func (d *dashboard) startLoad(rate float64, scenario string, seconds, readers int) error {
	if rate <= 0 {
		return errors.New("rate must be positive")
	}
	if scenario == "" {
		scenario = "normal"
	}
	d.stopLoad()
	var targets []string
	d.mu.Lock()
	for _, n := range d.nodes {
		if n.Up {
			targets = append(targets, n.P2P)
		}
	}
	d.mu.Unlock()
	if len(targets) == 0 {
		return errors.New("no live vnode to write to")
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	dir := filepath.Join(d.out, time.Now().Format("20060102-150405"))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	args := []string{"load", "-targets", strings.Join(targets, ","), "-issuer", d.issuer, "-rate", fmt.Sprint(rate),
		"-scenario", scenario, "-duration", fmt.Sprintf("%ds", seconds), "-workers", "2048", "-out", dir}
	if readers > 0 {
		args = append(args, "-readers", fmt.Sprint(readers), "-read-rate", fmt.Sprint(readers*20))
	}
	logf, err := os.Create(filepath.Join(dir, "load.log"))
	if err != nil {
		return err
	}
	cmd := exec.Command(self, args...)
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		logf.Close()
		return err
	}
	d.mu.Lock()
	d.load = dashLoad{Running: true, Rate: rate, Scenario: scenario, Started: time.Now(), Dir: dir, cmd: cmd}
	d.mu.Unlock()
	go func() {
		_ = cmd.Wait()
		logf.Close()
		d.mu.Lock()
		if d.load.cmd == cmd {
			d.load.Running = false
		}
		d.mu.Unlock()
	}()
	d.setAction(fmt.Sprintf("load %s at %.0f writes/s on %d vnodes", scenario, rate, len(targets)))
	return nil
}

func (d *dashboard) stopLoad() {
	d.mu.Lock()
	cmd := d.load.cmd
	running := d.load.Running
	d.load.Running, d.load.cmd = false, nil
	d.mu.Unlock()
	if cmd != nil && cmd.Process != nil && running {
		_ = cmd.Process.Signal(os.Interrupt)
		d.setAction("load stopped")
	}
}
