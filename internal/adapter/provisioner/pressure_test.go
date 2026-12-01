package provisioner

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/autoscale"
)

// pressureFixture is a provisioner over stub hooks: facts.sh prints
// facts.txt and spawn.sh adds a line to "spawned" for each vnode it starts.
type pressureFixture struct {
	t   *testing.T
	dir string
	s   *Server
}

func newPressureFixture(t *testing.T) *pressureFixture {
	t.Helper()
	f := &pressureFixture{t: t, dir: t.TempDir(), s: NewServer("key")}
	writeLocalStubs(t, f.dir, "0")
	f.script("facts.sh", "#!/bin/sh\ncat \"$(dirname \"$0\")/facts.txt\"\n")
	f.script("spawn.sh", "#!/bin/sh\necho \"$INDEXUS_PREFER_NEAR\" >>\"$(dirname \"$0\")/spawned\"\necho local-0\n")
	f.s.LaunchTemplateID, f.s.LocalDir, f.s.SpawnMaxExtra = "local", f.dir, 0
	f.s.ScaleCooldown, f.s.GlobalAPICooldown = time.Nanosecond, time.Nanosecond
	return f
}

func (f *pressureFixture) script(name, body string) {
	f.t.Helper()
	if err := os.WriteFile(filepath.Join(f.dir, name), []byte(body), 0o755); err != nil {
		f.t.Fatal(err)
	}
}

// facts reports a hot machine a hosting v1..v5 and an empty machine b whose
// agent shows receiving vnodes still joining.
func (f *pressureFixture) facts(receiving int) {
	f.t.Helper()
	hot := autoscale.MachineFacts{Running: 5, VNodes: []string{"v1", "v2", "v3", "v4", "v5"}, Cores: 4, CPUPct: 90, CPUOK: true}
	spare := autoscale.MachineFacts{Running: receiving, Free: 5 - receiving, Receiving: receiving, Cores: 4, CPUOK: true}
	lines := factsLine("http://a", hot) + "\n" + factsLine("http://b", spare) + "\n"
	if err := os.WriteFile(filepath.Join(f.dir, "facts.txt"), []byte(lines), 0o644); err != nil {
		f.t.Fatal(err)
	}
}

func (f *pressureFixture) ask(requester, reason string) (int, map[string]any) {
	f.t.Helper()
	body, _ := json.Marshal(map[string]any{"requester_id": requester, "prefer_near": "near-" + requester, "reason": reason, "spawn_count": 1})
	rec := httptest.NewRecorder()
	f.s.scale(rec, httptest.NewRequest(http.MethodPost, "/v1/scale", bytes.NewReader(body)))
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	time.Sleep(time.Millisecond) // past the nanosecond cooldowns
	return rec.Code, out
}

func (f *pressureFixture) spawned() int {
	raw, _ := os.ReadFile(filepath.Join(f.dir, "spawned"))
	return len(strings.Fields(string(raw)))
}

func coalesced(code int, out map[string]any) bool {
	return code == http.StatusOK && out["status"] == "already_starting" && out["coalesced"] == reasonHostPressure
}

// Five vnodes of one machine each report its pressure: one receiver starts,
// the four other requests are answered as handled, none as a failure.
func TestFiveVNodesUnderHostPressureStartOneReceiver(t *testing.T) {
	f := newPressureFixture(t)
	f.facts(0)
	if code, out := f.ask("v1", reasonHostPressure); code != http.StatusOK || out["action"] != "spawned" {
		t.Fatalf("first request: %d %v", code, out)
	}
	for _, v := range []string{"v2", "v3", "v4", "v5"} {
		if code, out := f.ask(v, reasonHostPressure); !coalesced(code, out) || out["machine"] != "http://a" {
			t.Fatalf("%s was not coalesced: %d %v", v, code, out)
		}
	}
	if f.spawned() != 1 || f.s.scaleCount != 1 || f.s.placementDecided["host_coalesced"] != 4 {
		t.Fatalf("spawned=%d scaleCount=%d decided=%v, want one physical decision", f.spawned(), f.s.scaleCount, f.s.placementDecided)
	}
	// Its own load is another need: such a request keeps today's behaviour.
	if code, out := f.ask("v2", "writes"); code != http.StatusOK || out["action"] != "spawned" {
		t.Fatalf("a request for the vnode's own load was coalesced: %d %v", code, out)
	}
	// So does a requester no agent reports: its machine is unknown.
	if code, out := f.ask("elsewhere", reasonHostPressure); code != http.StatusOK || out["action"] != "spawned" {
		t.Fatalf("unknown machine: %d %v", code, out)
	}
	if f.spawned() != 3 {
		t.Fatalf("spawned=%d want 3", f.spawned())
	}
}

// The relief lasts while its receiver joins and ends with the join.
func TestHostReliefEndsWhenItsReceiverHasJoined(t *testing.T) {
	f := newPressureFixture(t)
	f.facts(0)
	if code, out := f.ask("v1", reasonHostPressure); out["action"] != "spawned" {
		t.Fatalf("first request: %d %v", code, out)
	}
	relief := f.s.relief["http://a"]
	if relief == nil || relief.dest != "http://b" || !relief.placed {
		t.Fatalf("relief %+v", relief)
	}
	// The owner too waits for its receiver.
	if code, out := f.ask("v1", reasonHostPressure); !coalesced(code, out) {
		t.Fatalf("owner asked again while its receiver starts: %d %v", code, out)
	}
	f.facts(1) // the agent now shows the receiver, joining
	relief.at = time.Now().Add(-2 * placementMemory)
	if code, out := f.ask("v2", reasonHostPressure); !coalesced(code, out) {
		t.Fatalf("receiver still joining: %d %v", code, out)
	}
	f.facts(0) // joined
	if code, out := f.ask("v2", reasonHostPressure); out["action"] != "spawned" {
		t.Fatalf("after the join: %d %v", code, out)
	}
	if owner := f.s.relief["http://a"].owner; owner != "v2" || f.spawned() != 2 {
		t.Fatalf("owner=%s spawned=%d", owner, f.spawned())
	}
	// A receiver that never finishes does not hold the machine for ever.
	f.facts(1)
	f.s.relief["http://a"].at = time.Now().Add(-2 * targetPatience)
	if code, out := f.ask("v3", reasonHostPressure); out["action"] != "spawned" {
		t.Fatalf("after targetPatience: %d %v", code, out)
	}
}

// While the relief waits for a machine to boot, its owner's retries go
// through and the other vnodes are answered as handled. An owner that
// stopped asking gives the relief up.
func TestHostReliefWaitingForAMachineStaysWithItsOwner(t *testing.T) {
	f := newPressureFixture(t)
	f.facts(0)
	f.script("spawn.sh", "#!/bin/sh\necho try >>\"$(dirname \"$0\")/spawned\"\necho 'waiting for a new machine' >&2\nexit 1\n")
	if code, _ := f.ask("v1", reasonHostPressure); code != http.StatusInternalServerError {
		t.Fatalf("no machine yet: %d", code)
	}
	if code, out := f.ask("v2", reasonHostPressure); !coalesced(code, out) {
		t.Fatalf("v2 while v1 waits for a boot: %d %v", code, out)
	}
	if code, _ := f.ask("v1", reasonHostPressure); code != http.StatusInternalServerError || f.spawned() != 2 {
		t.Fatalf("the owner's retry did not reach the hook: %d, %d attempts", code, f.spawned())
	}
	f.s.relief["http://a"].at = time.Now().Add(-2 * reliefWait)
	if code, _ := f.ask("v2", reasonHostPressure); code != http.StatusInternalServerError || f.s.relief["http://a"].owner != "v2" {
		t.Fatalf("v2 did not take over: %d %+v", code, f.s.relief["http://a"])
	}
}

// Exercise the controller, its HTTP client and the real provisioner handler
// together. Only the machine inventory and process launch hooks are fixtures.
func TestSharedWriteReliefFromControllerToSpawn(t *testing.T) {
	f := newPressureFixture(t)
	f.facts(0)
	server := httptest.NewServer(http.HandlerFunc(f.s.scale))
	defer server.Close()
	tick := func(name string, urgent bool) {
		now := time.Unix(1800000000, 0)
		ctrl := autoscale.New(autoscale.Config{Enabled: true, WritesLimit: 50,
			DisableDiskSignal: true, Now: func() time.Time { return now }})
		ctrl.SetNearBuilder(func(reason string, _ int, _ string) []string {
			want := "writes"
			if urgent {
				want = "queue"
			}
			if reason != want {
				t.Fatalf("planner saw %q; want %q", reason, want)
			}
			return []string{"near-" + name}
		})
		in := autoscale.Input{SelfName: name, Resources: autoscale.ResourceSample{
			CPUPct: 99, CPUOK: true, HostCPUOK: true, HostCPUPct: 99, ProcessCPUPct: 22,
		}}
		done := make(chan struct{})
		send := func(req autoscale.Request) error {
			err := ctrl.PostRequest(server.URL, name, 0, 1, req)
			close(done)
			return err
		}
		ctrl.Tick(in, send)
		now = now.Add(ctrl.Config().PressureHold + time.Second)
		in.WriteRate = 450
		if urgent {
			in.OldestWait = ctrl.Config().QueueWaitLimit
		}
		ctrl.Tick(in, send)
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("missing scale request")
		}
	}
	for _, name := range []string{"v1", "v2", "v3", "v4", "v5"} {
		tick(name, false)
	}
	if got := f.spawned(); got != 1 {
		t.Fatalf("started %d receivers for one hot host, want 1", got)
	}
	tick("v2", true)
	if got := f.spawned(); got != 2 {
		t.Fatalf("urgent queue: started %d receivers in total, want 2", got)
	}
}

// askAt is ask with the requester's write rate.
func (f *pressureFixture) askAt(requester string, rate float64) (int, map[string]any) {
	f.t.Helper()
	body, _ := json.Marshal(map[string]any{"requester_id": requester, "prefer_near": "near-" + requester,
		"reason": reasonHostPressure, "spawn_count": 1, "write_rate": rate})
	rec := httptest.NewRecorder()
	f.s.scale(rec, httptest.NewRequest(http.MethodPost, "/v1/scale", bytes.NewReader(body)))
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	time.Sleep(time.Millisecond)
	return rec.Code, out
}

// hotAt reports machine a at cpu percent of its host, applying rate writes/s
// over v1..v5, and an empty machine b.
func (f *pressureFixture) hotAt(cpu, rate float64) {
	f.t.Helper()
	hot := autoscale.MachineFacts{Running: 5, VNodes: []string{"v1", "v2", "v3", "v4", "v5"}, Cores: 4,
		CPUPct: cpu, CPUOK: true, HostCPUPct: cpu, HostCPUOK: true,
		AppliedRate: &autoscale.AppliedRate{PerSecond: rate, AsOf: time.Now()}}
	spare := autoscale.MachineFacts{Free: 5, Cores: 4, CPUOK: true}
	lines := factsLine("http://a", hot) + "\n" + factsLine("http://b", spare) + "\n"
	if err := os.WriteFile(filepath.Join(f.dir, "facts.txt"), []byte(lines), 0o644); err != nil {
		f.t.Fatal(err)
	}
}

// HOST-RELIEF-2: a machine at 100 % for a 50 % target sheds half of its
// 3 600 writes/s; its vnodes carry 720 each and give half of that per piece:
// five pieces, one per vnode, prepared at once.
func TestAHotMachinePreparesWhatItsExcessNeeds(t *testing.T) {
	f := newPressureFixture(t)
	f.s.HostReliefTarget = 0.5
	f.hotAt(100, 3600)
	for _, v := range []string{"v1", "v2", "v3", "v4", "v5"} {
		if code, out := f.askAt(v, 720); code != http.StatusOK || out["action"] != "spawned" {
			t.Fatalf("%s: %d %v", v, code, out)
		}
	}
	if n := f.spawned(); n != 5 {
		t.Fatalf("spawned %d receivers, want 5", n)
	}
	// a vnode that already carries a piece is not given a second one
	if code, out := f.askAt("v1", 720); !coalesced(code, out) {
		t.Fatalf("v1 asked twice: %d %v", code, out)
	}
}

func TestAMachineJustOverItsTargetPreparesLess(t *testing.T) {
	f := newPressureFixture(t)
	f.s.HostReliefTarget = 0.5
	f.hotAt(60, 3600) // 600 writes/s too many: two pieces of 360
	started := 0
	for _, v := range []string{"v1", "v2", "v3", "v4", "v5"} {
		code, out := f.askAt(v, 720)
		switch {
		case code == http.StatusOK && out["action"] == "spawned":
			started++
		case !coalesced(code, out):
			t.Fatalf("%s: %d %v", v, code, out)
		}
	}
	if started != 2 || f.spawned() != 2 {
		t.Fatalf("started %d (spawned %d), want 2", started, f.spawned())
	}
}

func TestWithoutATargetAMachineKeepsOneReliefAtATime(t *testing.T) {
	f := newPressureFixture(t)
	f.hotAt(100, 3600)
	for _, v := range []string{"v1", "v2", "v3"} {
		f.askAt(v, 720)
	}
	if n := f.spawned(); n != 1 {
		t.Fatalf("spawned %d receivers, want 1 (HOST-RELIEF-1)", n)
	}
}
