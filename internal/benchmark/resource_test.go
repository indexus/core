package benchmark

import (
	"context"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/mesh"
)

func TestMachineSlotsSerializeServiceDemandWithoutNestedDeadlock(t *testing.T) {
	n := &network{
		nodes:    map[string]*mesh.Service{},
		handlers: map[string]func(context.Context, mesh.Request) (mesh.Response, error){},
		machine:  map[string]int{"node": 0},
		slots:    map[int]chan struct{}{0: make(chan struct{}, 1)},
		service:  20 * time.Millisecond,
	}
	n.handlers["node"] = func(ctx context.Context, request mesh.Request) (mesh.Response, error) {
		if request.Kind == "outer" {
			return n.exchange(ctx, 0, "node", mesh.Request{Kind: "inner"})
		}
		return mesh.Response{}, nil
	}
	begin := time.Now()
	var wait sync.WaitGroup
	for range 2 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			if _, err := n.exchange(context.Background(), clientMachine, "node", mesh.Request{Kind: "exchange"}); err != nil {
				t.Errorf("exchange: %v", err)
			}
		}()
	}
	wait.Wait()
	if elapsed := time.Since(begin); elapsed < 35*time.Millisecond {
		t.Fatalf("one-slot machine did not serialize service demand: %s", elapsed)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := n.exchange(ctx, clientMachine, "node", mesh.Request{Kind: "outer"}); err != nil {
		t.Fatalf("nested same-machine request deadlocked: %v", err)
	}
}

func TestFormatProgressIncludesPublicRootPreview(t *testing.T) {
	line := formatProgress(
		Sample{
			Seconds:               12.5,
			Scheduled:             1000,
			ACK:                   900,
			Rejected:              10,
			Queue:                 90,
			OfferedRPS:            200,
			ACKRPS:                180,
			SummaryRows:           875,
			SummaryOwnerConflicts: 0,
			PendingTransfers:      1,
		},
		[]Sample{{Rows: 400}, {Rows: 500}},
		2,
		1,
		0,
		"drain",
	)
	for _, want := range []string{"phase=drain", "ack=900", "@=875", "lag=25", "vnodes=2", "machines=2", "spawns=1", "blocked=0", "moving=1", "rows=[400,500]"} {
		if !strings.Contains(line, want) {
			t.Fatalf("progress %q missing %q", line, want)
		}
	}
}

func TestUnlimitedMachinePlacementOpensAnotherMachine(t *testing.T) {
	fixture := &meshNodes{members: []*vnode{{machine: 0}, {machine: 1}}}
	s := &scaler{
		machines: 2,
		fixture:  fixture,
		config: Config{
			MaxVNodesPerMachine: 1,
			MaxMachines:         0,
		},
	}
	machine, fresh, ok := s.placement()
	if !ok || !fresh || machine != 2 {
		t.Fatalf("unlimited placement = machine %d fresh=%v ok=%v", machine, fresh, ok)
	}
}

func TestMachineSlotIsCreatedForDynamicallyOpenedMachine(t *testing.T) {
	n := &network{
		nodes:    map[string]*mesh.Service{},
		handlers: map[string]func(context.Context, mesh.Request) (mesh.Response, error){},
		machine:  map[string]int{},
		slots:    map[int]chan struct{}{},
		slotSize: 2,
	}
	n.register("dynamic", 7, nil, func(context.Context, mesh.Request) (mesh.Response, error) {
		return mesh.Response{}, nil
	})
	if n.slots[7] == nil || cap(n.slots[7]) != 2 {
		t.Fatalf("dynamic machine slot capacity = %d", cap(n.slots[7]))
	}
}

func TestQuietPeriodKeepsSummaryObservationAlive(t *testing.T) {
	c := testConfig()
	c.Items = 8
	c.Rates = []float64{200}
	c.JoinAt = 0
	c.Nodes, c.Machines, c.Summaries = 1, 1, true
	c.UpdateSeconds = .02
	c.QuietSeconds = .1
	c.DrainSeconds = 2
	d, err := Generate(c)
	if err != nil {
		t.Fatal(err)
	}
	result, err := Run(context.Background(), c, d, filepath.Join(t.TempDir(), "run"))
	if err != nil {
		t.Fatal(err)
	}
	if quiet := result.DurationSeconds - result.LoadSeconds; quiet < .09 {
		t.Fatalf("quiet period = %.3fs, want at least 0.09s", quiet)
	}
	if len(result.Samples) == 0 || result.SummaryFinalLagRows != 0 {
		t.Fatalf("quiet observation incomplete: samples=%d lag=%d", len(result.Samples), result.SummaryFinalLagRows)
	}
}

func TestCapacityNoteFlagsOverSubscribedClients(t *testing.T) {
	c := Config{Rates: []float64{1200}, Workers: 64, LatencyMS: 50, MachineServiceMS: 5, MachineSlots: 2, Machines: 1}
	note := CapacityNote(c)
	for _, want := range []string{"clients≈", "WARNING", "raise -workers"} {
		if !strings.Contains(note, want) {
			t.Fatalf("note %q missing %q", note, want)
		}
	}
	c.Workers = 512
	c.Rates = []float64{100}
	if note := CapacityNote(c); strings.Contains(note, "raise -workers") {
		t.Fatalf("well-provisioned clients flagged: %q", note)
	}
	if note := CapacityNote(c); !strings.Contains(note, "machine-sleep-tokens≈") {
		t.Fatalf("note %q missing machine-sleep-tokens", note)
	}
}
