package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/indexus/go-indexus-core/internal/autoscale"
)

// agent owns a fixed number of node slots on one machine, so one machine can
// host several vnodes and a cluster is rebuilt without recreating machines:
//
//	POST /spawn[?genesis=1&wait=ready&prefer_near=&compaction=&items=&provisioner=&bootstrap=]
//	POST /restart?slot=i   crash (SIGKILL) and restart a slot on the same disk
//	POST /kill?slot=i      crash a slot and leave it down
//	POST /reset            kill every slot and wipe the disks
//	GET  /count            "running free"
//	GET  /facts            resource facts of the machine, for placement
//	GET  /slots            per-slot state
//
// The provisioner's spawn hook (ops/experiment/elastic) calls /spawn, so a
// scale-up is bounded by the slots paid for. A slot is free again once its
// process exits: a retired vnode leaving (retired_exit_seconds) or a crash.
type slot struct {
	options  spawnOptions
	cmd      *exec.Cmd
	started  time.Time
	exited   time.Time
	exitCode int
	done     chan struct{}
	// What the node's own /metrics said lately (see observeSlot).
	name    string
	joining bool
	cpu     []cpuSample
	// items is the node's advisory owned item count, when it reports one.
	items   int64
	itemsOK bool
}

// cpuSample is a node's cumulative CPU time read at a given moment.
type cpuSample struct {
	at      time.Time
	seconds float64
}

// factsEvery and cpuSamples make the CPU window of /facts: the last
// cpuSamples readings, one every factsEvery (10 s). Short enough to see a
// join start, long enough not to follow one commit burst.
const (
	factsEvery = 2 * time.Second
	cpuSamples = 6
)

// record keeps what the node reported; the caller holds the agent's mutex.
func (s *slot) record(name string, joining bool, cpuSeconds float64, now time.Time) {
	s.name, s.joining = name, joining
	s.cpu = append(s.cpu, cpuSample{now, cpuSeconds})
	if len(s.cpu) > cpuSamples {
		s.cpu = s.cpu[1:]
	}
}

// cores is the CPU the node used over its window, in cores; ok is false
// until two readings exist.
func (s *slot) cores() (float64, bool) {
	if len(s.cpu) < 2 {
		return 0, false
	}
	first, last := s.cpu[0], s.cpu[len(s.cpu)-1]
	elapsed := last.at.Sub(first.at).Seconds()
	if elapsed <= 0 {
		return 0, false
	}
	return max(0, last.seconds-first.seconds) / elapsed, true
}

// existingDir is dir or its nearest existing parent: the slot directory is
// only created by the first spawn, and its disk is measured before.
func existingDir(dir string) string {
	for {
		if _, err := os.Stat(dir); err == nil || dir == filepath.Dir(dir) {
			return dir
		}
		dir = filepath.Dir(dir)
	}
}

// machineFacts sums the slots into what placement reads. A live node whose
// CPU is not known yet (just started, or an old node that does not answer
// while it joins) counts as receiving: its machine is paying for a join.
func machineFacts(slots []*slot, cores int, host autoscale.ResourceSample) autoscale.MachineFacts {
	f := autoscale.MachineFacts{Cores: cores, CPUOK: true}
	used := 0.0
	for _, s := range slots {
		if s == nil || !s.exited.IsZero() {
			f.Free++
			continue
		}
		f.Running++
		if s.name != "" {
			f.VNodes = append(f.VNodes, s.name)
			if s.itemsOK {
				if f.Items == nil {
					f.Items = map[string]int64{}
				}
				f.Items[s.name] = s.items
			}
		}
		c, measured := s.cores()
		used += c
		if s.joining || !measured {
			f.Receiving++
		}
	}
	f.CPUPct = 100 * used / float64(max(cores, 1))
	f.MemOK = host.MemTotal > 0
	f.MemFreePct = 100 - host.MemPct
	f.DiskOK, f.DiskFreePct = host.DiskOK, host.DiskFreePct
	return f
}

type spawnOptions struct {
	Genesis     bool   `json:"genesis,omitempty"`
	PreferNear  string `json:"prefer_near,omitempty"`
	Compaction  bool   `json:"compaction"`
	Items       int    `json:"items_per_vnode,omitempty"`
	Provisioner string `json:"provisioner,omitempty"`
	Bootstrap   string `json:"bootstrap,omitempty"`
	RetiredExit int    `json:"retired_exit_seconds,omitempty"`
	Replication string `json:"replication,omitempty"`
	// ReplicaMachine: "endpoint" when the agent's slots share one host
	// and should count as machines of their own.
	ReplicaMachine string `json:"replication_machine,omitempty"`
}

type agentConfig struct {
	slots                int
	node, dir, advertise string
	issuer               string
	p2pBase, monBase     int
	debugBase            int
	dataBytes            int64
	defaults             spawnOptions
	host                 string
	ca                   string // with a CA directory, slots serve TLS
	writeCap             float64
	writeDemand          float64
	resourceSignals      bool
	copySlots            int
}

func agent(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("agent", flag.ExitOnError)
	listen := fs.String("listen", ":22100", "agent HTTP address")
	var c agentConfig
	fs.IntVar(&c.slots, "slots", 4, "node processes this machine may run")
	idleExit := fs.Duration("idle-exit", 0, "stop the agent (release the machine) once it has run nodes and none has been alive for this long; 0 never")
	fs.StringVar(&c.node, "node", "node", "node binary")
	fs.StringVar(&c.dir, "dir", "/tmp/indexus-slots", "slot data directory")
	fs.StringVar(&c.advertise, "advertise", "127.0.0.1", "address peers reach this machine at")
	fs.StringVar(&c.issuer, "issuer", "", "issuer URL")
	fs.StringVar(&c.defaults.Bootstrap, "bootstrap", "", "default bootstrap p2p URL for joining nodes")
	fs.StringVar(&c.defaults.Provisioner, "provisioner", "", "default provisioner URL; empty disables scaling")
	fs.IntVar(&c.p2pBase, "p2p-base", 21100, "slot i listens on p2p-base+i")
	fs.IntVar(&c.monBase, "mon-base", 19100, "slot i monitors on mon-base+i")
	fs.IntVar(&c.debugBase, "debug-base", 0, "slot i serves loopback profiling on debug-base+i (node built with -tags diagnostic); 0 is off")
	fs.Int64Var(&c.dataBytes, "data-bytes", 1<<30, "limits.data_bytes per node")
	fs.BoolVar(&c.defaults.Compaction, "compaction", true, "default: let cool vnodes fold (COLD-2)")
	// Off by default: on 2026-11-15 a retired vnode that exited 60 s after its
	// witnessed retirement was still contacted by rebalance while some zones
	// stayed fenced. Until that is understood, retired vnodes keep forwarding.
	fs.IntVar(&c.defaults.RetiredExit, "retired-exit", 0, "seconds a retired vnode keeps forwarding before it exits and frees its slot; 0 keeps it (default)")
	fs.StringVar(&c.defaults.Replication, "replication", "", "default node replication: \"\" off, sync or ack")
	fs.StringVar(&c.defaults.ReplicaMachine, "replication-machine", "", "default replication_machine: \"\" (host) or endpoint")
	fs.IntVar(&c.defaults.Items, "items-per-vnode", 0, "default owned-item scale threshold; resource signals controlled by -resource-signals")
	fs.Float64Var(&c.writeCap, "write-cap", 0, "limits.writes_per_second per node (CAP-2): makes the vnode, not the host, the bottleneck; 0 is no cap")
	fs.Float64Var(&c.writeDemand, "writes-per-vnode", 0, "scale-up threshold in demanded writes/s, independent of the write cap; 0 disables")
	fs.BoolVar(&c.resourceSignals, "resource-signals", false, "keep CPU, memory and disk scale signals active alongside item/write thresholds")
	fs.IntVar(&c.copySlots, "copy-slots", 0, "transfer copies at once on this machine, shared by its nodes (HOST-COPY-1); 0 is half the cores, negative no budget")
	fs.StringVar(&c.ca, "ca", "", "CA directory from `experiment ca`; slots then serve TLS and HTTP/3 (NET-1)")
	_ = fs.Parse(args)
	scheme := "http"
	if c.ca != "" {
		scheme = "https"
		// The agent, its nodes and their peers all trust the run's CA.
		_ = os.Setenv("SSL_CERT_FILE", filepath.Join(c.ca, "ca.crt"))
	}
	if c.issuer == "" {
		return fmt.Errorf("agent needs -issuer")
	}
	c.host, _ = os.Hostname()
	hostCPU := &hostCPUMeter{}
	_, _ = hostCPU.sample()
	slots := make([]*slot, c.slots)
	var mu sync.Mutex
	alive := func(s *slot) bool { return s != nil && s.exited.IsZero() }

	writeConfig := func(dir string, i int, o spawnOptions) (string, error) {
		network := map[string]any{"listen": fmt.Sprintf("0.0.0.0:%d", c.p2pBase+i), "monitoring": fmt.Sprintf("0.0.0.0:%d", c.monBase+i), "advertise": []string{c.advertise}}
		if !o.Genesis {
			network["bootstrap"] = []string{o.Bootstrap}
		}
		identity := map[string]any{"network": "experiment", "cluster": "experiment", "issuer": c.issuer}
		if o.PreferNear != "" {
			identity["prefer_near"] = o.PreferNear // a target: each attempt gets a fresh name (SPAWN-1)
		}
		limits := map[string]any{"data_bytes": c.dataBytes, "writes_per_second": c.writeCap}
		if budget, err := filepath.Abs(filepath.Join(c.dir, "copy-budget")); err == nil && c.copySlots >= 0 {
			// One directory for every slot: the nodes of this machine share it.
			limits["copy_budget_directory"], limits["copy_slots"] = budget, c.copySlots
		}
		cfg := map[string]any{
			"storage":  map[string]any{"path": dir + "/backup", "identity_directory": dir},
			"identity": identity, "network": network,
			"limits":     limits,
			"compaction": o.Compaction,
		}
		if o.RetiredExit > 0 {
			cfg["retired_exit_seconds"] = o.RetiredExit
		}
		if o.Replication != "" {
			cfg["replication"] = o.Replication
			if o.ReplicaMachine != "" {
				cfg["replication_machine"] = o.ReplicaMachine
			}
		}
		if o.Provisioner != "" {
			cfg["provisioner"] = o.Provisioner
			if o.Items > 0 || c.writeDemand > 0 || c.resourceSignals {
				cfg["scaling"] = map[string]any{"items_per_vnode": o.Items, "writes_per_vnode": c.writeDemand, "resource_signals": c.resourceSignals}
			}
		}
		if c.ca != "" {
			if err := issue(c.ca, dir, []string{c.advertise, "127.0.0.1"}); err != nil {
				return "", err
			}
			network["tls_directory"] = dir
		}
		raw, _ := json.MarshalIndent(cfg, "", "  ")
		path := dir + "/node.json"
		return path, os.WriteFile(path, raw, 0o644)
	}

	// keepLog moves slot i's node log out of the slot before its disk is
	// wiped: the passes of a campaign reuse the slots, and the logs of
	// every pass are read after it (history/<unix time>-<slot>/node.log).
	keepLog := func(i int) {
		from := filepath.Join(c.dir, strconv.Itoa(i), "node.log")
		if _, err := os.Stat(from); err != nil {
			return
		}
		to := filepath.Join(filepath.Dir(c.dir), "history", fmt.Sprintf("%d-%d", time.Now().UnixNano(), i))
		if os.MkdirAll(to, 0o755) == nil {
			_ = os.Rename(from, filepath.Join(to, "node.log"))
		}
	}

	// start runs slot i's node; the caller holds mu. fresh wipes the disk.
	start := func(i int, o spawnOptions, fresh bool) error {
		dir := filepath.Join(c.dir, strconv.Itoa(i))
		if fresh {
			keepLog(i)
			_ = os.RemoveAll(dir)
		}
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		path, err := writeConfig(dir, i, o)
		if err != nil {
			return err
		}
		logf, err := os.OpenFile(dir+"/node.log", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		if fresh && o.Genesis {
			init := exec.Command(c.node, "init", "-config", path)
			init.Stdout, init.Stderr = logf, logf
			if err := init.Run(); err != nil {
				logf.Close()
				return fmt.Errorf("genesis init: %w", err)
			}
		}
		cmd := exec.Command(c.node, "serve", "-config", path)
		cmd.Env = append(os.Environ(), "INDEXUS_DEBUG_STACKS=1") // /debug/stacks for the sentinel
		if os.Getenv("GOMEMLIMIT") == "" {
			// The slots of this machine share its memory.
			cmd.Env = append(cmd.Env, fmt.Sprintf("GOMEMLIMIT=%d", autoscale.HeapShareOfHost(c.slots)))
		}
		if c.debugBase > 0 {
			cmd.Env = append(cmd.Env, fmt.Sprintf("INDEXUS_LOCAL_DEBUG_PORT=%d", c.debugBase+i))
		}
		cmd.Stdout, cmd.Stderr = logf, logf
		if err := cmd.Start(); err != nil {
			logf.Close()
			return err
		}
		s := &slot{options: o, cmd: cmd, started: time.Now(), done: make(chan struct{})}
		slots[i] = s
		go func() {
			err := cmd.Wait()
			logf.Close()
			mu.Lock()
			s.exited, s.exitCode = time.Now(), cmd.ProcessState.ExitCode()
			mu.Unlock()
			close(s.done)
			log.Printf("slot %d exited after %s: %v", i, time.Since(s.started).Round(time.Second), err)
		}()
		log.Printf("slot %d started %+v", i, o)
		return nil
	}

	// wait polls slot i's status: up, or client ready so that the next
	// joiner's JOIN-1 hint already sees it.
	wait := func(i int, ready bool) {
		url := fmt.Sprintf("%s://127.0.0.1:%d/status", scheme, c.monBase+i)
		for t := 0; t < 720; t++ {
			if res, err := client.Get(url); err == nil {
				body, _ := io.ReadAll(res.Body)
				res.Body.Close()
				if !ready || strings.Contains(string(body), `"client_ready":true`) {
					return
				}
			}
			time.Sleep(250 * time.Millisecond)
		}
	}

	crash := func(i int) (*slot, error) {
		mu.Lock()
		s := slots[i]
		if alive(s) {
			_ = s.cmd.Process.Signal(syscall.SIGKILL)
		}
		mu.Unlock()
		if s == nil {
			return nil, fmt.Errorf("slot %d never started", i)
		}
		<-s.done
		return s, nil
	}

	slotArg := func(r *http.Request) (int, error) {
		i, err := strconv.Atoi(r.URL.Query().Get("slot"))
		if err != nil || i < 0 || i >= c.slots {
			return 0, fmt.Errorf("bad slot")
		}
		return i, nil
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/spawn", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		o := c.defaults
		o.Genesis = q.Get("genesis") == "1"
		o.PreferNear = q.Get("prefer_near")
		if v := q.Get("compaction"); v != "" {
			o.Compaction = v == "true"
		}
		if v := q.Get("items"); v != "" {
			o.Items, _ = strconv.Atoi(v)
		}
		if q.Has("provisioner") {
			o.Provisioner = q.Get("provisioner")
		}
		if v := q.Get("bootstrap"); v != "" {
			o.Bootstrap = v
		}
		if !o.Genesis && o.Bootstrap == "" {
			http.Error(w, "no bootstrap", http.StatusBadRequest)
			return
		}
		mu.Lock()
		i := -1
		for j, s := range slots {
			if !alive(s) {
				i = j
				break
			}
		}
		err := fmt.Errorf("no free slot")
		if i >= 0 {
			err = start(i, o, true)
		}
		mu.Unlock()
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		wait(i, q.Get("wait") == "ready" && !o.Genesis)
		fmt.Fprintf(w, "local-%s-%d\n", c.host, i)
	})
	mux.HandleFunc("/restart", func(w http.ResponseWriter, r *http.Request) {
		i, err := slotArg(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s, err := crash(i)
		if err == nil {
			mu.Lock()
			err = start(i, s.options, false) // same disk: a genesis is not initialized again
			mu.Unlock()
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "restarted", i)
	})
	mux.HandleFunc("/kill", func(w http.ResponseWriter, r *http.Request) {
		i, err := slotArg(r)
		if err == nil {
			_, err = crash(i)
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		fmt.Fprintln(w, "killed", i)
	})
	mux.HandleFunc("/reset", func(w http.ResponseWriter, r *http.Request) {
		for i := range slots {
			_, _ = crash(i)
		}
		mu.Lock()
		for i := range slots {
			slots[i] = nil
		}
		for i := range slots {
			keepLog(i)
		}
		_ = os.RemoveAll(c.dir)
		mu.Unlock()
		fmt.Fprintln(w, "reset")
	})
	mux.HandleFunc("/count", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		n := 0
		for _, s := range slots {
			if alive(s) {
				n++
			}
		}
		mu.Unlock()
		fmt.Fprintf(w, "%d %d\n", n, c.slots-n)
	})
	// observe reads every live node's /metrics: its name, whether it is
	// still joining and its CPU time. The node measures, the agent sums.
	observe := func() {
		for i := range slots {
			mu.Lock()
			s := slots[i]
			live := alive(s)
			mu.Unlock()
			if !live {
				continue
			}
			var m struct {
				Name    string `json:"name"`
				Joining bool   `json:"joining"`
				Process struct {
					CPUSeconds float64 `json:"cpu_seconds"`
				} `json:"process"`
				Storage struct {
					Items *int64 `json:"items"`
				} `json:"storage"`
			}
			// One second: an old node does not answer while it joins, and
			// must not delay the reading of the other slots.
			call, cancel := context.WithTimeout(ctx, time.Second)
			req, _ := http.NewRequestWithContext(call, http.MethodGet, fmt.Sprintf("%s://127.0.0.1:%d/metrics", scheme, c.monBase+i), nil)
			res, err := client.Do(req)
			if err == nil {
				err = json.NewDecoder(res.Body).Decode(&m)
				res.Body.Close()
			}
			cancel()
			if err != nil || res.StatusCode != http.StatusOK {
				continue
			}
			mu.Lock()
			s.record(m.Name, m.Joining, m.Process.CPUSeconds, time.Now())
			s.items, s.itemsOK = 0, m.Storage.Items != nil
			if s.itemsOK {
				s.items = *m.Storage.Items
			}
			mu.Unlock()
		}
	}
	go func() {
		for ctx.Err() == nil {
			observe()
			time.Sleep(factsEvery)
		}
	}()
	mux.HandleFunc("/profile", func(w http.ResponseWriter, r *http.Request) {
		relayProfile(w, r, c.debugBase, c.slots, "http://127.0.0.1")
	})
	mux.HandleFunc("/facts", func(w http.ResponseWriter, r *http.Request) {
		host := autoscale.SampleResources(existingDir(c.dir))
		mu.Lock()
		facts := machineFacts(slots, runtime.NumCPU(), host)
		mu.Unlock()
		if measured, ok := hostCPU.sample(); ok {
			facts.HostCPUPct, facts.HostCPUOK = measured, true
			facts.CPUPct = max(facts.CPUPct, measured)
		}
		if ready, known := autoscale.ReceiverOffer(facts); known {
			facts.ReceiverReady = &ready
		}
		_ = json.NewEncoder(w).Encode(facts)
	})
	mux.HandleFunc("/slots", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		var out []map[string]any
		for i, s := range slots {
			row := map[string]any{"slot": i, "p2p": fmt.Sprintf("%s://%s:%d", scheme, c.advertise, c.p2pBase+i), "monitor": fmt.Sprintf("%s://%s:%d", scheme, c.advertise, c.monBase+i)}
			if s != nil {
				row["alive"], row["started"], row["options"] = alive(s), s.started, s.options
				if !alive(s) {
					row["exited"], row["exit_code"] = s.exited, s.exitCode
				}
			}
			out = append(out, row)
		}
		_ = json.NewEncoder(w).Encode(out)
	})
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: mux}
	if *idleExit > 0 {
		// Scale-down of machines: a machine whose vnodes all folded away is
		// released. One that never ran a node is a spare and stays.
		go func() {
			var idleSince time.Time
			for range time.Tick(time.Second) {
				mu.Lock()
				ran, live := false, 0
				for _, s := range slots {
					ran = ran || s != nil
					if alive(s) {
						live++
					}
				}
				mu.Unlock()
				switch {
				case !ran || live > 0:
					idleSince = time.Time{}
				case idleSince.IsZero():
					idleSince = time.Now()
				case time.Since(idleSince) >= *idleExit:
					log.Printf("agent: no live node for %s, releasing the machine", *idleExit)
					_ = server.Close()
					return
				}
			}
		}()
	}
	go func() { <-ctx.Done(); _ = server.Close() }()
	log.Printf("agent: %d slots on %s", c.slots, *listen)
	err = server.Serve(listener)
	mu.Lock()
	for _, s := range slots {
		if alive(s) {
			_ = s.cmd.Process.Signal(os.Interrupt)
		}
	}
	mu.Unlock()
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}

// profileSecondsMax bounds one CPU profile relayed by the agent.
const profileSecondsMax = 60

// relayProfile serves GET /profile?slot=I&seconds=N: the CPU profile of slot
// I's node, read from its loopback profiling port. The node only listens on
// loopback (internal/diagnostics), so the agent is the way to profile a
// receiver from another machine of the experiment. 404 when profiling is off.
func relayProfile(w http.ResponseWriter, r *http.Request, debugBase, slots int, origin string) {
	if debugBase <= 0 {
		http.Error(w, "profiling is off: start the agent with -debug-base and a node built with -tags diagnostic", http.StatusNotFound)
		return
	}
	i, err := strconv.Atoi(r.URL.Query().Get("slot"))
	if err != nil || i < 0 || i >= slots {
		http.Error(w, "slot out of range", http.StatusBadRequest)
		return
	}
	seconds := 10
	if raw := r.URL.Query().Get("seconds"); raw != "" {
		if seconds, err = strconv.Atoi(raw); err != nil || seconds < 1 || seconds > profileSecondsMax {
			http.Error(w, fmt.Sprintf("seconds must be 1 to %d", profileSecondsMax), http.StatusBadRequest)
			return
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), time.Duration(seconds+10)*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s:%d/debug/pprof/profile?seconds=%d", origin, debugBase+i, seconds), nil)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer response.Body.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(response.StatusCode)
	_, _ = io.Copy(w, response.Body)
}
