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
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// agent owns a fixed number of node slots on one machine, so one machine can
// host several vnodes and a cluster is rebuilt without recreating machines:
//
//	POST /spawn[?genesis=1&wait=ready&prefer_near=&compaction=&items=&provisioner=&bootstrap=]
//	POST /restart?slot=i   crash (SIGKILL) and restart a slot on the same disk
//	POST /kill?slot=i      crash a slot and leave it down
//	POST /reset            kill every slot and wipe the disks
//	GET  /count            "running free"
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
	dataBytes            int64
	defaults             spawnOptions
	host                 string
	ca                   string // with a CA directory, slots serve TLS
	writeCap             float64
	writeDemand          float64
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
	fs.Int64Var(&c.dataBytes, "data-bytes", 1<<30, "limits.data_bytes per node")
	fs.BoolVar(&c.defaults.Compaction, "compaction", true, "default: let cool vnodes fold (COLD-2)")
	// Off by default: on 2026-11-15 a retired vnode that exited 60 s after its
	// witnessed retirement was still contacted by rebalance while some zones
	// stayed fenced. Until that is understood, retired vnodes keep forwarding.
	fs.IntVar(&c.defaults.RetiredExit, "retired-exit", 0, "seconds a retired vnode keeps forwarding before it exits and frees its slot; 0 keeps it (default)")
	fs.StringVar(&c.defaults.Replication, "replication", "", "default node replication: \"\" off, sync or ack")
	fs.StringVar(&c.defaults.ReplicaMachine, "replication-machine", "", "default replication_machine: \"\" (host) or endpoint")
	fs.IntVar(&c.defaults.Items, "items-per-vnode", 0, "default scale-up threshold in owned items (resource signals off); 0 keeps node defaults")
	fs.Float64Var(&c.writeCap, "write-cap", 0, "limits.writes_per_second per node (CAP-2): makes the vnode, not the host, the bottleneck; 0 is no cap")
	fs.Float64Var(&c.writeDemand, "writes-per-vnode", 0, "scale-up threshold in demanded writes/s, independent of the write cap; 0 disables")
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
		cfg := map[string]any{
			"storage":  map[string]any{"path": dir + "/backup", "identity_directory": dir},
			"identity": identity, "network": network,
			"limits":     map[string]any{"data_bytes": c.dataBytes, "writes_per_second": c.writeCap},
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
			if o.Items > 0 || c.writeDemand > 0 {
				cfg["scaling"] = map[string]any{"items_per_vnode": o.Items, "writes_per_vnode": c.writeDemand, "resource_signals": false}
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
