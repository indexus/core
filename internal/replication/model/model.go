// Package model is a bounded executable specification, independent of the runtime.
// Durable transitions are atomic; see README.md for the abstraction boundary.
package model

import (
	"fmt"
	"math/rand"
	"strings"
)

// Fault selects a deliberately incorrect protocol rule.
type Fault uint8

const (
	NoFault Fault = iota
	LocalACK
	UncheckedElection
	EarlyPromotion
)

type Kind uint8

const (
	Write Kind = iota
	Barrier
	Transfer
	Install
	Promote
)

type Entry struct {
	Term, ID int
	Kind     Kind
	Target   int
}
type Node struct {
	// Term, Vote, Log, Applied and State survive a process crash.
	Term, Vote int
	Log        []Entry
	Applied    int
	State      Authority
	Up, Leader bool
	Votes      [4]bool
}
type Authority struct {
	Fenced          bool
	Barrier, Holder int
	Installed       bool
}
type Message struct {
	Kind           string
	From, To, Term int
	Log            []Entry
	Granted        bool
}
type Commitment struct {
	Term, LatestElection int
	Copies, Voters       [4]bool
	Prefix               []Entry
}
type Election struct {
	Member, Term  int
	Required, Log []Entry
}
type Ack struct {
	Index  int
	Entry  Entry
	Copies [4]bool
}
type Promotion struct {
	Index    int
	Prefix   []Entry
	Old, New [4]bool
	Copies   [4]bool
}

// Model has three voters and one initially empty learner on separate disks.
// Commit/election certificates are atomic abstraction steps, not transport APIs.
type Model struct {
	Nodes      [4]Node
	Voters     [4]bool
	Links      [4][4]bool
	Queue      []Message
	Committed  []Entry
	ACKs       []Ack
	Promotions []Promotion
	Elected    map[int]int
	Elections  []Election
	History    []Entry
	Conflict   bool
	Commits    []Commitment
	ConfigTerm int
	Fault      Fault
	nextID     int
}

func New(f Fault) *Model {
	m := &Model{Fault: f, Voters: [4]bool{true, true, true, false}, Elected: map[int]int{}}
	for i := range m.Nodes {
		m.Nodes[i] = Node{Vote: -1, Up: true, State: Authority{Holder: 0, Installed: true}}
		for j := range m.Links[i] {
			m.Links[i][j] = true
		}
	}
	return m
}
func copyLog(l []Entry) []Entry { return append([]Entry(nil), l...) }
func prefix(a, b []Entry) bool {
	if len(a) > len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
func quorum(set, votes [4]bool) bool {
	n, k := 0, 0
	for i, v := range set {
		if v {
			n++
			if votes[i] {
				k++
			}
		}
	}
	return k > n/2
}
func (m *Model) send(msg Message) { msg.Log = copyLog(msg.Log); m.Queue = append(m.Queue, msg) }
func (m *Model) advance(n *Node, term int) {
	if term > n.Term {
		n.Term = term
		n.Vote = -1
		n.Leader = false
		n.Votes = [4]bool{}
	}
}

// Campaign persists a new term and self vote before sending RequestVote.
func (m *Model) Campaign(id int) {
	n := &m.Nodes[id]
	if !n.Up || !m.Voters[id] {
		return
	}
	n.Term++
	n.Vote = id
	n.Leader = false
	n.Votes = [4]bool{}
	n.Votes[id] = true
	for j, v := range m.Voters {
		if v && j != id {
			m.send(Message{Kind: "vote", From: id, To: j, Term: n.Term, Log: n.Log})
		}
	}
}
func upToDate(a, b []Entry) bool {
	at, bt := 0, 0
	if len(a) > 0 {
		at = a[len(a)-1].Term
	}
	if len(b) > 0 {
		bt = b[len(b)-1].Term
	}
	return at > bt || at == bt && len(a) >= len(b)
}
func (m *Model) Replicate(id int) {
	n := &m.Nodes[id]
	if !n.Up || !n.Leader {
		return
	}
	for j := range m.Nodes {
		if j != id {
			m.send(Message{Kind: "append", From: id, To: j, Term: n.Term, Log: n.Log})
		}
	}
}

// Deliver consumes one queued message. A partition or crashed recipient drops it.
func (m *Model) Deliver(at int) {
	if at < 0 || at >= len(m.Queue) {
		return
	}
	msg := m.Queue[at]
	m.Queue = append(m.Queue[:at], m.Queue[at+1:]...)
	if !m.Links[msg.From][msg.To] || !m.Nodes[msg.To].Up {
		return
	}
	n := &m.Nodes[msg.To]
	if msg.Term < n.Term {
		return
	}
	m.advance(n, msg.Term)
	switch msg.Kind {
	case "vote":
		grant := m.Voters[msg.From] && m.Voters[msg.To] && (n.Vote == -1 || n.Vote == msg.From) && (m.Fault == UncheckedElection || upToDate(msg.Log, n.Log))
		if grant {
			n.Vote = msg.From
		}
		m.send(Message{Kind: "ballot", From: msg.To, To: msg.From, Term: n.Term, Granted: grant})
	case "ballot":
		if msg.Granted && n.Vote == msg.To && m.Voters[msg.From] {
			n.Votes[msg.From] = true
		}
		if quorum(m.Voters, n.Votes) && n.Vote == msg.To {
			// A certificate must still belong to this configuration. Promotion invalidates
			// in-flight old certificates by requiring a strictly newer election term.
			if n.Term <= m.ConfigTerm {
				return
			}
			n.Leader = true
			if prior, ok := m.Elected[n.Term]; ok && prior != msg.To {
				m.Conflict = true
				return
			} // Check reports durable conflicting votes too.
			if _, ok := m.Elected[n.Term]; !ok {
				m.Elections = append(m.Elections, Election{msg.To, n.Term, copyLog(m.Committed), copyLog(n.Log)})
			}
			m.Elected[n.Term] = msg.To
		}
	case "append":
		// A full-log append abstracts the prevIndex/prevTerm exchange: a shorter
		// delayed copy cannot truncate a matching suffix. Conflicts may truncate.
		k := 0
		for k < len(n.Log) && k < len(msg.Log) && n.Log[k] == msg.Log[k] {
			k++
		}
		if k < len(n.Log) && k < len(msg.Log) {
			n.Log = append(copyLog(n.Log[:k]), msg.Log[k:]...)
		} else if len(msg.Log) > len(n.Log) {
			n.Log = copyLog(msg.Log)
		}
		n.Leader = false
	}
}
func state(log []Entry) Authority {
	s := Authority{Holder: 0, Installed: true}
	for i, e := range log {
		switch e.Kind {
		case Barrier:
			s.Fenced = true
			s.Barrier = i + 1
		case Transfer:
			s.Holder = e.Target
			s.Installed = false
		case Install:
			s.Installed = true
		case Promote:
			s.Fenced = false
		}
	}
	return s
}
func (m *Model) Propose(id int, kind Kind) {
	n := &m.Nodes[id]
	if !n.Up || !n.Leader || n.Term <= m.ConfigTerm {
		return
	}
	// One outstanding command; use only local applied knowledge. An isolated
	// former primary may propose a conflicting suffix but cannot certify it.
	if n.Applied != len(n.Log) {
		return
	}
	s := n.State
	switch kind {
	case Write:
		if s.Fenced || !s.Installed {
			return
		}
	case Barrier:
		if s.Fenced || s.Holder != 0 {
			return
		}
	case Transfer:
		if !s.Fenced || s.Holder != 0 {
			return
		}
	case Install:
		if s.Holder != 3 || s.Installed {
			return
		}
	case Promote:
		if !s.Fenced || !s.Installed || s.Holder != 3 || !m.Voters[0] {
			return
		}
	}
	m.nextID++
	n.Log = append(n.Log, Entry{Term: n.Term, ID: m.nextID, Kind: kind, Target: 3})
	if m.Fault == LocalACK && kind == Write {
		var copies [4]bool
		copies[id] = true
		m.ACKs = append(m.ACKs, Ack{len(n.Log), n.Log[len(n.Log)-1], copies})
	}
}
func (m *Model) copies(log []Entry) (out [4]bool) {
	for i := range m.Nodes {
		out[i] = prefix(log, m.Nodes[i].Log)
	}
	return
}

// Commit models a fresh quorum confirmation, stronger than an asynchronously
// received AppendEntries reply: each counted voter is up, reachable, in the
// leader's term and has fsynced the exact prefix. It intentionally omits leases.
func (m *Model) Commit(id int) {
	n := &m.Nodes[id]
	if !n.Up || !n.Leader || n.Term <= m.ConfigTerm || prefix(n.Log, m.Committed) {
		return
	}
	copies := m.copies(n.Log)
	var live [4]bool
	for j := range live {
		live[j] = copies[j] && m.Nodes[j].Up && m.Nodes[j].Term == n.Term && m.Links[id][j] && m.Links[j][id]
	}
	if !quorum(m.Voters, live) || n.Log[len(n.Log)-1].Term != n.Term {
		return
	}
	// Commit only one outstanding entry; inherited uncommitted suffixes are
	// completed by a current-term barrier (the explicit Seal action below).
	promotion := false
	start := 0
	for start < len(n.Log) && start < len(m.Committed) && n.Log[start] == m.Committed[start] {
		start++
	}
	for _, e := range n.Log[start:] {
		if e.Kind == Promote {
			promotion = true
		}
	}
	latest := 0
	for term := range m.Elected {
		if term > latest {
			latest = term
		}
	}
	m.Commits = append(m.Commits, Commitment{n.Term, latest, live, m.Voters, copyLog(n.Log)})
	if promotion {
		next := [4]bool{false, true, true, true}
		// Atomic joint certificate: both old and new majorities, learner through F
		// and all committed control entries, before activating the new configuration.
		if m.Fault != EarlyPromotion && (!copies[3] || !quorum(next, live)) {
			return
		}
		m.Promotions = append(m.Promotions, Promotion{len(n.Log), copyLog(n.Log), m.Voters, next, copies})
		m.Voters = next
		m.ConfigTerm = n.Term
		for j := range m.Nodes {
			m.Nodes[j].Leader = false
		}
	}
	m.Committed = copyLog(n.Log)
	if !prefix(m.History, m.Committed) {
		m.Conflict = true
	}
	m.History = copyLog(m.Committed)
}

// Seal appends a current-term no-op with a fresh ID
// to recover an inherited suffix. It is never a client operation.
func (m *Model) Seal(id int) {
	n := &m.Nodes[id]
	if !n.Up || !n.Leader || n.Term <= m.ConfigTerm || len(n.Log) <= len(m.Committed) || n.Log[len(n.Log)-1].Term == n.Term {
		return
	}
	// Preserve control ordering: seal must not be a Write while fenced.
	m.nextID++
	n.Log = append(n.Log, Entry{Term: n.Term, ID: m.nextID, Kind: Noop})
}

const Noop Kind = 5

func (m *Model) Apply(id int) {
	n := &m.Nodes[id]
	if !n.Up {
		return
	}
	if prefix(m.Committed, n.Log) {
		n.Applied = len(m.Committed)
		n.State = state(m.Committed)
	}
}
func (m *Model) ACK(id int) {
	n := &m.Nodes[id]
	if !n.Up || !n.Leader {
		return
	}
	for i := 0; i < n.Applied; i++ {
		if n.Log[i].Kind == Write {
			m.ACKs = append(m.ACKs, Ack{i + 1, n.Log[i], m.copies(n.Log[:i+1])})
		}
	}
}
func (m *Model) Crash(id int)   { n := &m.Nodes[id]; n.Up = false; n.Leader = false; n.Votes = [4]bool{} }
func (m *Model) Restart(id int) { m.Nodes[id].Up = true }

// Check is an independent history oracle. It never authorizes a transition.
func (m *Model) Check() error {
	for _, c := range m.Commits {
		if c.Term < c.LatestElection {
			return fmt.Errorf("REP-3: superseded term %d committed after term %d", c.Term, c.LatestElection)
		}
		if !quorum(c.Voters, c.Copies) {
			return fmt.Errorf("REP-1: commit without voting quorum")
		}
	}
	for _, a := range m.ACKs {
		count := 0
		for _, v := range a.Copies {
			if v {
				count++
			}
		}
		if count < 2 || a.Index > len(m.Committed) || m.Committed[a.Index-1] != a.Entry {
			return fmt.Errorf("REP-1: ACK index %d without committed two-disk evidence", a.Index)
		}
	}
	for term, id := range m.Elected {
		for j := range m.Nodes {
			n := &m.Nodes[j]
			if n.Term == term && n.Leader && j != id {
				return fmt.Errorf("REP-3: two leaders term %d", term)
			}
		}
	}
	if m.Conflict {
		return fmt.Errorf("REP-2/REP-3: conflicting commit or election")
	}
	for _, e := range m.Elections {
		if !prefix(e.Required, e.Log) {
			return fmt.Errorf("REP-2: elected member %d lost committed prefix", e.Member)
		}
	}
	for i := range m.Committed {
		copies := m.copies(m.Committed[:i+1])
		count := 0
		for _, v := range copies {
			if v {
				count++
			}
		}
		if count < 2 {
			return fmt.Errorf("REP-2: committed index %d lost majority", i+1)
		}
	}
	for _, p := range m.Promotions {
		if !p.Copies[3] || !quorum(p.Old, p.Copies) || !quorum(p.New, p.Copies) {
			return fmt.Errorf("REP-5: learner promoted without catch-up/joint certificate")
		}
	}
	for i := range m.Nodes {
		n := &m.Nodes[i]
		if n.Applied > len(n.Log) || n.Applied > len(m.Committed) || !prefix(n.Log[:n.Applied], m.Committed) || n.State != state(n.Log[:n.Applied]) {
			return fmt.Errorf("REP-4: application differs from committed prefix")
		}
	}
	// Losing any one process must leave all committed data AND control recoverable
	// from a surviving old/new voting majority union. This is a safety check, not
	// eventual progress under an unfair scheduler or a permanent partition.
	for lost := range m.Nodes {
		for k := range m.Committed {
			found := false
			for j := range m.Nodes {
				if j != lost && prefix(m.Committed[:k+1], m.Nodes[j].Log) {
					found = true
				}
			}
			if !found {
				return fmt.Errorf("REP-6: loss of member %d loses transfer/data index %d", lost, k+1)
			}
		}
	}
	return nil
}

// Action is a replayable external event. Delivery indexes refer to the queue
// at that step, so replay and minimization use exactly the same event stream.
type Action struct {
	Kind string
	A, B int
}

func (a Action) String() string { return fmt.Sprintf("%s(%d,%d)", a.Kind, a.A, a.B) }
func (m *Model) Step(a Action) {
	switch a.Kind {
	case "campaign":
		m.Campaign(a.A)
	case "replicate":
		m.Replicate(a.A)
	case "deliver":
		m.Deliver(a.A)
	case "drop":
		if a.A < len(m.Queue) {
			m.Queue = append(m.Queue[:a.A], m.Queue[a.A+1:]...)
		}
	case "duplicate":
		if a.A < len(m.Queue) && len(m.Queue) < 64 {
			m.send(m.Queue[a.A])
		}
	case "partition":
		m.Links[a.A][a.B] = false
		m.Links[a.B][a.A] = false
	case "heal":
		m.Links[a.A][a.B] = true
		m.Links[a.B][a.A] = true
	case "crash":
		m.Crash(a.A)
	case "restart":
		m.Restart(a.A)
	case "write":
		m.Propose(a.A, Write)
	case "fence":
		m.Propose(a.A, Barrier)
	case "transfer":
		m.Propose(a.A, Transfer)
	case "install":
		m.Propose(a.A, Install)
	case "promote":
		m.Propose(a.A, Promote)
	case "commit":
		m.Commit(a.A)
	case "apply":
		m.Apply(a.A)
	case "ack":
		m.ACK(a.A)
	case "seal":
		m.Seal(a.A)
	}
	// Queue bounded without assuming eventual delivery.
	if len(m.Queue) > 64 {
		m.Queue = m.Queue[len(m.Queue)-64:]
	}
}

var actions = []string{"campaign", "replicate", "replicate", "write", "commit", "apply", "ack", "fence", "transfer", "install", "promote", "seal", "crash", "restart", "partition", "heal"}

func Explore(seed int64, steps int, fault Fault) ([]Action, error) {
	r := rand.New(rand.NewSource(seed))
	m := New(fault)
	trace := make([]Action, 0, steps)
	// Seeded warm-up visits each durable transfer boundary before adversarial
	// scheduling. All warm-up events are replayed and checked too; a third of
	// seeds start without it to cover elections from the completely empty state.
	run := func(a Action) error { trace = append(trace, a); m.Step(a); return m.Check() }
	drain := func() error {
		for len(m.Queue) > 0 {
			if err := run(Action{Kind: "deliver", A: r.Intn(len(m.Queue))}); err != nil {
				return err
			}
		}
		return nil
	}
	if seed%3 != 0 && steps >= 64 {
		if err := run(Action{Kind: "campaign", A: 0}); err != nil {
			return Minimize(trace, fault), err
		}
		if err := drain(); err != nil {
			return Minimize(trace, fault), err
		}
		plan := []string{"write", "fence", "transfer", "install", "promote"}
		for _, kind := range plan[:1+r.Intn(5)] {
			for _, a := range []Action{{Kind: kind, A: 0}, {Kind: "replicate", A: 0}} {
				if err := run(a); err != nil {
					return Minimize(trace, fault), err
				}
			}
			if err := drain(); err != nil {
				return Minimize(trace, fault), err
			}
			for _, a := range []Action{{Kind: "commit", A: 0}, {Kind: "apply", A: 0}, {Kind: "ack", A: 0}} {
				if err := run(a); err != nil {
					return Minimize(trace, fault), err
				}
			}
		}
	}
	for len(trace) < steps {
		a := Action{Kind: actions[r.Intn(len(actions))], A: r.Intn(4), B: r.Intn(4)}
		if len(m.Queue) > 0 && r.Intn(2) == 0 {
			a.Kind = "deliver"
			a.A = r.Intn(len(m.Queue))
			if r.Intn(8) == 0 {
				a.Kind = "drop"
			}
			if r.Intn(8) == 0 {
				a.Kind = "duplicate"
			}
		}
		trace = append(trace, a)
		m.Step(a)
		if err := m.Check(); err != nil {
			return Minimize(trace, fault), err
		}
	}
	return trace, nil
}
func Replay(trace []Action, f Fault) error {
	m := New(f)
	for _, a := range trace {
		m.Step(a)
		if err := m.Check(); err != nil {
			return err
		}
	}
	return nil
}

// Minimize returns a 1-minimal failing trace: deleting any single remaining
// event no longer fails. This is not a globally shortest counterexample.
func Minimize(trace []Action, f Fault) []Action {
	out := append([]Action(nil), trace...)
	for changed := true; changed; {
		changed = false
		for i := 0; i < len(out); i++ {
			candidate := append(append([]Action(nil), out[:i]...), out[i+1:]...)
			if Replay(candidate, f) != nil {
				out = candidate
				changed = true
				break
			}
		}
	}
	return out
}
func Format(trace []Action) string {
	var b strings.Builder
	for i, a := range trace {
		fmt.Fprintf(&b, "%03d %s\n", i, a)
	}
	return b.String()
}
