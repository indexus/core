package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/indexus/go-indexus-core/internal/autoscale"
	"github.com/indexus/go-indexus-core/internal/peerscale"
)

// With -peer-scale a machine needs no provisioner (PEER-SCALE). Its vnodes
// ask their own agent for a peer; the agent offers half of the vnode to the
// coolest machines it heard of, and starts a machine when it holds a whole
// machine's worth of what the fleet lacks. The agent measures, carries the
// messages and runs the commands; internal/peerscale decides.
type peerAgent struct {
	peer   *peerscale.Peer
	self   string  // the address its peers reach it at
	target float64 // CPU the machine should not exceed, percent
	client *http.Client
	// peersCmd prints the addresses of machines to meet, one per line. It
	// runs while the machine knows nobody. bootCmd starts one machine.
	peersCmd, bootCmd string
	// record appends one line to the log of the machine's decisions.
	record func(format string, args ...any)

	mu      sync.Mutex
	round   int
	noted   time.Time
	refused time.Time      // when a start was last refused; only tick reads it
	failed  map[string]int // exchanges a peer did not answer, in a row
}

// peerWindow is how long a load must be seen to count: the CPU window of
// the agent.
const peerWindow = cpuSamples * factsEvery

// peerTries is how many machines a vnode is offered to before its request
// waits for the next round.
const peerTries = 3

func newPeerAgent(self string, target float64, boot time.Duration, peersCmd, bootCmd, logPath string) *peerAgent {
	if target <= 0 {
		target = 50
	}
	a := &peerAgent{
		peer:     peerscale.New(peerscale.Config{Self: self, Target: target, Window: peerWindow, BootTook: boot}),
		self:     self,
		target:   target,
		client:   &http.Client{Timeout: 2 * time.Second},
		peersCmd: peersCmd,
		bootCmd:  bootCmd,
		failed:   map[string]int{},
	}
	a.record = func(format string, args ...any) {
		line := time.Now().Format("15:04:05") + " peer: " + fmt.Sprintf(format, args...)
		log.Print(line)
		if logPath == "" {
			return
		}
		if f, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644); err == nil {
			fmt.Fprintln(f, line)
			f.Close()
		}
	}
	return a
}

// tick is one round of the machine: it measures, meets the peers it knows
// nobody of, exchanges with one peer per XOR distance, and starts the
// machines it holds the credit for.
func (a *peerAgent) tick(ctx context.Context, facts autoscale.MachineFacts, joinTook time.Duration) {
	writes := -1.0
	if facts.AppliedRate != nil {
		writes = facts.AppliedRate.PerSecond
	}
	a.peer.Observe(facts.CPUPct, writes, joinTook)
	if a.peer.Known() == 0 && a.peersCmd != "" {
		if out, err := shell(ctx, a.peersCmd, 10*time.Second); err == nil {
			a.peer.Learn(strings.Fields(out)...)
		}
	}
	a.mu.Lock()
	a.round++
	round := a.round
	a.mu.Unlock()
	var wg sync.WaitGroup
	for _, addr := range a.peer.Partners(round) {
		wg.Go(func() { a.exchange(ctx, addr) })
	}
	wg.Wait()
	for range a.peer.Boots() {
		out, err := shell(ctx, a.bootCmd, 30*time.Second)
		if err != nil {
			// The cap, most often: said once a window, asked again each round.
			if time.Since(a.refused) >= peerWindow {
				a.refused = time.Now()
				a.record("no machine started: %v %s", err, strings.TrimSpace(out))
			}
			break
		}
		a.peer.Started()
		a.record("started a machine: %s state=%+v", strings.TrimSpace(out), a.peer.State())
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if s := a.peer.State(); time.Since(a.noted) >= peerWindow && (s.Load > a.target || s.Credit > 0 || s.Starting > 0) {
		a.noted = time.Now()
		a.record("load=%.0f ahead=%.0f credit=%.2f starting=%d known=%d hot=%s", s.Load, s.Ahead, s.Credit, s.Starting, s.Known, s.Hot.Round(time.Second))
	}
}

// exchange says hello to one peer and takes its answer. A peer that does
// not answer three rounds in a row is forgotten.
func (a *peerAgent) exchange(ctx context.Context, addr string) {
	var answer peerscale.Message
	err := a.post(ctx, addr+"/v1/gossip", a.peer.Hello(), &answer)
	a.mu.Lock()
	defer a.mu.Unlock()
	if err != nil || answer.From != addr {
		if a.failed[addr]++; a.failed[addr] >= 3 {
			delete(a.failed, addr)
			a.peer.Forget(addr)
		}
		return
	}
	delete(a.failed, addr)
	a.peer.Heard(answer)
}

func (a *peerAgent) post(ctx context.Context, url string, in, out any) error {
	body, _ := json.Marshal(in)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	res, err := a.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d", res.StatusCode)
	}
	return json.NewDecoder(res.Body).Decode(out)
}

// shell executes one shell command and returns what it printed.
func shell(ctx context.Context, command string, limit time.Duration) (string, error) {
	if command == "" {
		return "", fmt.Errorf("no command")
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	out, err := exec.CommandContext(ctx, "sh", "-c", command).CombinedOutput()
	return string(out), err
}

// gossip answers the hello of a peer.
func (a *peerAgent) gossip(w http.ResponseWriter, r *http.Request) {
	var hello peerscale.Message
	if json.NewDecoder(r.Body).Decode(&hello) != nil || hello.From == "" {
		http.Error(w, "bad hello", http.StatusBadRequest)
		return
	}
	_ = json.NewEncoder(w).Encode(a.peer.Hear(hello))
}

// scaleAsk is what a vnode sends to ask for a peer (autoscale.PostRequest).
type scaleAsk struct {
	RequesterID string `json:"requester_id"`
	PreferNear  string `json:"prefer_near"`
	Reason      string `json:"reason"`
	Signal      string `json:"signal"`
}

// relieves reports an ask made because the machine has too much to do: a
// vnode over its write limit on a busy machine, CPU, a queue. Any other ask
// is for the vnode's own sake: too many items, memory, disk.
func (q scaleAsk) relieves() bool {
	switch q.Signal {
	case "writes", "cpu", "cpu_rise", "queue":
		return true
	}
	return q.Reason == autoscale.ReasonHostPressure
}

// scale answers a vnode of this machine that asks for a peer, as the
// provisioner did: 200 when a vnode was started near its target, 429 with
// the time to wait otherwise. half is what half the vnode uses of the
// machine, in percent.
func (a *peerAgent) scale(w http.ResponseWriter, r *http.Request, half func(name string) float64) {
	var ask scaleAsk
	if json.NewDecoder(r.Body).Decode(&ask) != nil || ask.PreferNear == "" {
		http.Error(w, `{"error":"invalid json"}`, http.StatusBadRequest)
		return
	}
	relief, part, load := ask.relieves(), half(ask.RequesterID), a.peer.Load()
	takers := a.peer.Roomy()
	if relief {
		takers = a.peer.Takers(part)
	} else {
		takers = append(takers, a.self) // a vnode that must split may do so at home
	}
	for _, taker := range takers[:min(len(takers), peerTries)] {
		target := taker + "/spawn?prefer_near=" + url.QueryEscape(ask.PreferNear)
		if relief {
			target += "&giver=" + url.QueryEscape(a.self) + "&from=" + strconv.FormatFloat(load, 'f', 2, 64) + "&half=" + strconv.FormatFloat(part, 'f', 2, 64)
		}
		// As long as the provisioner's hook waited for the agent it chose.
		call, cancel := context.WithTimeout(r.Context(), time.Minute)
		req, _ := http.NewRequestWithContext(call, http.MethodPost, target, nil)
		res, err := (&http.Client{}).Do(req)
		cancel()
		if err != nil {
			continue
		}
		res.Body.Close()
		if res.StatusCode != http.StatusOK {
			continue
		}
		if relief {
			a.peer.Gave(taker, part)
		}
		a.record("gave requester=%s signal=%s half=%.1f load=%.0f taker=%s near=%s", ask.RequesterID, ask.Signal, part, load, taker, ask.PreferNear)
		_ = json.NewEncoder(w).Encode(map[string]any{"action": "spawned", "machine": taker, "prefer_near": ask.PreferNear, "requester_id": ask.RequesterID})
		return
	}
	a.record("no taker requester=%s signal=%s half=%.1f load=%.0f offered=%d", ask.RequesterID, ask.Signal, part, load, min(len(takers), peerTries))
	w.WriteHeader(http.StatusTooManyRequests)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": "no_taker", "retry_after_ms": (2 * factsEvery).Milliseconds()})
}

// admit decides a spawn another machine asks for with its address, the load
// it carries and the half it offers. It reports whether the request named a giver, the
// half, and whether this machine takes it.
func (a *peerAgent) admit(q url.Values) (asked bool, half float64, ok bool) {
	if !q.Has("from") {
		return false, 0, true
	}
	from, errFrom := strconv.ParseFloat(q.Get("from"), 64)
	half, errHalf := strconv.ParseFloat(q.Get("half"), 64)
	if errFrom != nil || errHalf != nil || half < 0 {
		return true, 0, false
	}
	return true, half, a.peer.Take(q.Get("giver"), from, half)
}
