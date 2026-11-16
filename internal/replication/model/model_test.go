package model

import (
	"flag"
	"fmt"
	"strings"
	"testing"
	"time"
)

var selectedFault = flag.String("model-fault", "none", "injected defect: none, local-ack, unchecked-election, early-promotion")
var selectedSeed = flag.Int64("model-seed", -1, "single exploration seed; -1 explores all seeds")

const seeds = 4000
const steps = 320

func TestExplore(t *testing.T) {
	start := time.Now()
	faults := map[string]Fault{"none": NoFault, "local-ack": LocalACK, "unchecked-election": UncheckedElection, "early-promotion": EarlyPromotion}
	fault, ok := faults[*selectedFault]
	if !ok {
		t.Fatalf("unknown model-fault %q", *selectedFault)
	}
	first, last := int64(0), int64(seeds)
	if *selectedSeed >= 0 {
		first = *selectedSeed
		last = first + 1
	}
	for seed := first; seed < last; seed++ {
		if time.Since(start) > 50*time.Second {
			t.Fatalf("time budget exceeded after %d seeds", seed)
		}
		trace, err := Explore(seed, steps, fault)
		if err != nil {
			t.Fatalf("seed=%d: %v\n1-minimal trace:\n%s", seed, err, Format(trace))
		}
	}
	t.Logf("%d seeds x %d events in %s", last-first, steps, time.Since(start))
}

// Scripted events use the same Step/Check/replay engine as random exploration.
// No oracle state is patched to manufacture counterexamples.
func act(k string, a int) Action { return Action{Kind: k, A: a} }
func drain(m *Model, trace *[]Action) {
	for len(m.Queue) > 0 {
		a := act("deliver", 0)
		*trace = append(*trace, a)
		m.Step(a)
	}
}
func event(m *Model, trace *[]Action, k string, id int) {
	a := act(k, id)
	*trace = append(*trace, a)
	m.Step(a)
}
func elect(m *Model, trace *[]Action, id int) { event(m, trace, "campaign", id); drain(m, trace) }
func command(m *Model, trace *[]Action, id int, k string) {
	event(m, trace, k, id)
	event(m, trace, "replicate", id)
	drain(m, trace)
	event(m, trace, "commit", id)
	for j := range m.Nodes {
		event(m, trace, "apply", j)
	}
}

func TestFaults(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fault Fault
		want  string
	}{
		{"local-fsync-ACK", LocalACK, "REP-1"},
		{"election-without-log-check", UncheckedElection, "REP-2"},
		{"promotion-before-catch-up", EarlyPromotion, "REP-5"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := New(tc.fault)
			var trace []Action
			elect(m, &trace, 0)
			switch tc.fault {
			case LocalACK:
				event(m, &trace, "write", 0)
			case UncheckedElection:
				// Member 2 does not receive the committed write but can contact voter 1.
				a := Action{Kind: "partition", A: 0, B: 2}
				trace = append(trace, a)
				m.Step(a)
				command(m, &trace, 0, "write")
				event(m, &trace, "crash", 0)
				elect(m, &trace, 2)
			case EarlyPromotion:
				a := Action{Kind: "partition", A: 0, B: 3}
				trace = append(trace, a)
				m.Step(a)
				command(m, &trace, 0, "write")
				command(m, &trace, 0, "fence")
				command(m, &trace, 0, "transfer")
				command(m, &trace, 0, "install")
				command(m, &trace, 0, "promote")
			}
			err := Replay(trace, tc.fault)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("fault not detected as %s: %v", tc.want, err)
			}
			minimal := Minimize(trace, tc.fault)
			for i := range minimal {
				smaller := append(append([]Action(nil), minimal[:i]...), minimal[i+1:]...)
				if Replay(smaller, tc.fault) != nil {
					t.Fatal("trace is not 1-minimal")
				}
			}
			if err := Replay(trace, NoFault); err != nil {
				t.Fatalf("control with fault disabled: %v", err)
			}
			t.Logf("detected %s: %v\n1-minimal trace (%d events):\n%s", tc.name, err, len(minimal), Format(minimal))
		})
	}
}

func TestTransferSurvivesPrimaryLoss(t *testing.T) {
	// Kill the primary at each durable boundary. Remaining voters elect, catch
	// up the learner, and finish exactly the same transfer without reopening F.
	for boundary := 0; boundary <= 5; boundary++ {
		t.Run(fmt.Sprint(boundary), func(t *testing.T) {
			m := New(NoFault)
			var trace []Action
			elect(m, &trace, 0)
			plan := []string{"write", "fence", "transfer", "install", "promote"}
			for _, k := range plan[:boundary] {
				command(m, &trace, 0, k)
			}
			event(m, &trace, "crash", 0)
			elect(m, &trace, 1)
			for _, k := range plan[boundary:] {
				command(m, &trace, 1, k)
			}
			if err := Replay(trace, NoFault); err != nil {
				t.Fatalf("%v\n%s", err, Format(trace))
			}
			if len(m.Committed) != 5 || m.Voters[0] || !m.Voters[3] {
				t.Fatalf("transfer did not finish: committed=%d config=%v", len(m.Committed), m.Voters)
			}
			// Election after reconfiguration and a new client write.
			elect(m, &trace, 3)
			command(m, &trace, 3, "write")
			event(m, &trace, "ack", 3)
			if err := Replay(trace, NoFault); err != nil {
				t.Fatal(err)
			}
			if len(m.ACKs) == 0 || m.Nodes[3].State.Fenced || m.Nodes[3].State.Holder != 3 {
				t.Fatal("destination cannot serve")
			}
		})
	}
}

func TestStalePrimaryCannotCommit(t *testing.T) {
	m := New(NoFault)
	var trace []Action
	elect(m, &trace, 0)
	command(m, &trace, 0, "write")
	event(m, &trace, "ack", 0)
	for _, j := range []int{1, 2} {
		a := Action{Kind: "partition", A: 0, B: j}
		trace = append(trace, a)
		m.Step(a)
	}
	elect(m, &trace, 1)
	command(m, &trace, 1, "write")
	event(m, &trace, "ack", 1)
	before := len(m.Committed)
	// The old primary still believes itself leader. Its proposal cannot engage.
	event(m, &trace, "write", 0)
	if len(m.Nodes[0].Log) != before || m.Nodes[0].Log[before-1] == m.Committed[before-1] {
		t.Fatal("stale primary did not exercise a conflicting local proposal")
	}
	event(m, &trace, "replicate", 0)
	drain(m, &trace)
	event(m, &trace, "commit", 0)
	if len(m.Committed) != before {
		t.Fatal("isolated old primary committed")
	}
	event(m, &trace, "crash", 0)
	event(m, &trace, "restart", 0)
	for _, j := range []int{1, 2} {
		a := Action{Kind: "heal", A: 0, B: j}
		trace = append(trace, a)
		m.Step(a)
	}
	event(m, &trace, "replicate", 1)
	drain(m, &trace)
	event(m, &trace, "apply", 0)
	if err := Replay(trace, NoFault); err != nil {
		t.Fatalf("%v\n%s", err, Format(trace))
	}
	if m.Nodes[0].Leader || !prefix(m.Committed, m.Nodes[0].Log) {
		t.Fatal("restarted former primary did not catch up")
	}
}

func TestInheritedUncommittedControl(t *testing.T) {
	m := New(NoFault)
	var trace []Action
	elect(m, &trace, 0)
	command(m, &trace, 0, "write")
	// Fence is fsynced on the replicas but the primary dies before committing.
	event(m, &trace, "fence", 0)
	event(m, &trace, "replicate", 0)
	drain(m, &trace)
	event(m, &trace, "crash", 0)
	elect(m, &trace, 1)
	event(m, &trace, "seal", 1)
	event(m, &trace, "replicate", 1)
	drain(m, &trace)
	event(m, &trace, "commit", 1)
	event(m, &trace, "apply", 1)
	if !m.Nodes[1].State.Fenced {
		t.Fatal("inherited fence not committed by current-term no-op")
	}
	for _, k := range []string{"transfer", "install", "promote"} {
		command(m, &trace, 1, k)
	}
	if err := Replay(trace, NoFault); err != nil {
		t.Fatalf("%v\n%s", err, Format(trace))
	}
	if !m.Voters[3] {
		t.Fatal("inherited transfer did not finish")
	}
}
