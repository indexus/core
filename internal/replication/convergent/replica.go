package convergent

import "errors"

// Member names a replica of a zone: a vnode, or its machine.
type Member string

// Config holds the timers of section 5, in local milliseconds.
type Config struct {
	Beat    int64 // heartbeat period of the owner
	Suspect int64 // silence after which a replica enters fallback
	Ack     int64 // wait for a replica's copy before a local ACK
}

func DefaultConfig() Config { return Config{Beat: 500, Suspect: 3000, Ack: 1000} }

type Kind uint8

const (
	Heartbeat      Kind = iota // owner -> replica: Sent, Delta.Vector
	HeartbeatReply             // replica -> owner: Sent echoed, Delta of what the owner misses
	Push                       // owner -> replica: Delta
	PushAck                    // replica -> owner: Delta.Vector
)

type Message struct {
	Kind     Kind
	From, To Member
	Sent     int64 // owner's local time of the heartbeat
	Delta    Delta
}

type Durability uint8

const (
	Replicated Durability = iota // on the owner and at least one replica
	Local                        // on one store only
)

type Mode uint8

const (
	Healthy Mode = iota
	Fallback
)

// Ack is the answer to a client write.
type Ack struct {
	RequestID  string
	Result     Version
	Durability Durability
	Mode       Mode
	At         int64 // local time of the ACK
}

var (
	ErrRedirect        = errors.New("convergent: not the owner and not in fallback")
	ErrRequestConflict = errors.New("convergent: request ID reused for another command")
)

type peer struct {
	vector Vector // merged from every report: a lower bound of its state
	fresh  int64  // Sent of the newest heartbeat it answered; -1 if none
}

type pending struct {
	rid    string
	result Version
	issued int64
}

// Replica is one member of R(z) for one zone. It is driven by a transport
// and a clock: every method takes the local time and returns nothing to
// send; messages accumulate in Outbox and ACKs in Acks.
type Replica struct {
	Self    Member
	Inc     Incarnation
	Members []Member // R(z); Members[0] is the owner
	Cfg     Config
	State   *State // durable

	heard    int64 // local time the owner was last heard
	fallback bool
	lastBeat int64
	peers    map[Member]*peer
	waiting  []pending

	Outbox []Message
	Acks   []Ack
	// FallbackEntries counts entries into fallback, for tests.
	FallbackEntries int
}

// Open starts a replica on a durable state at local time now. After a crash,
// state is the disk content; everything else is rebuilt.
func Open(self Member, inc Incarnation, members []Member, cfg Config, state *State, now int64) *Replica {
	if state == nil {
		state = NewState()
	}
	r := &Replica{Self: self, Inc: inc, Members: members, Cfg: cfg, State: state, heard: now, lastBeat: now - cfg.Beat, peers: map[Member]*peer{}}
	for _, m := range members[1:] {
		r.peers[m] = &peer{vector: NewVector(), fresh: -1}
	}
	return r
}

func (r *Replica) IsOwner() bool    { return r.Self == r.Members[0] }
func (r *Replica) InFallback() bool { return r.fallback }

func (r *Replica) send(m Message) {
	m.From = r.Self
	r.Outbox = append(r.Outbox, m)
}

// Write handles a client write. Healthy: only the owner accepts, and the ACK
// waits for a replica's copy or for Cfg.Ack. Fallback: a replica accepts and
// ACKs at once, with local durability.
func (r *Replica) Write(now int64, rid, id string, deleted bool, value int64) error {
	if !r.IsOwner() && !r.fallback {
		return ErrRedirect
	}
	command := contentDigest(id, deleted, value)
	if prior, ok := r.State.Receipts[rid]; ok {
		if prior.Command != command {
			return ErrRequestConflict
		}
		r.ack(now, rid, prior.Result, Local)
		return nil
	}
	ver := uint64(1)
	if cur, ok := r.State.Records[id]; ok {
		ver = cur.Ver + 1
	}
	dot := Dot{r.Inc, r.State.Vector.Base[r.Inc] + 1}
	v := NewVersion(id, ver, deleted, value, dot)
	r.State.Apply(v)
	r.State.ApplyReceipt(Receipt{RequestID: rid, Command: command, Result: v})
	if r.fallback {
		r.ack(now, rid, v, Local)
		return nil
	}
	r.waiting = append(r.waiting, pending{rid, v, now})
	for _, m := range r.Members[1:] {
		r.send(Message{Kind: Push, To: m, Delta: r.State.DeltaSince(r.peers[m].vector)})
	}
	return nil
}

func (r *Replica) ack(now int64, rid string, v Version, d Durability) {
	mode := Healthy
	if r.fallback {
		mode = Fallback
	}
	r.Acks = append(r.Acks, Ack{RequestID: rid, Result: v, Durability: d, Mode: mode, At: now})
}

// Tick advances timers: heartbeats and late ACKs on the owner, suspicion on
// a replica.
func (r *Replica) Tick(now int64) {
	if r.IsOwner() {
		if now-r.lastBeat >= r.Cfg.Beat {
			r.lastBeat = now
			for _, m := range r.Members[1:] {
				r.send(Message{Kind: Heartbeat, To: m, Sent: now, Delta: Delta{Vector: r.State.Vector.Clone()}})
			}
		}
		r.release(now)
		return
	}
	if !r.fallback && now-r.heard >= r.Cfg.Suspect {
		r.fallback = true
		r.FallbackEntries++
	}
}

// release ACKs waiting writes that a replica holds, or that waited Cfg.Ack.
func (r *Replica) release(now int64) {
	kept := r.waiting[:0]
	for _, w := range r.waiting {
		copied := false
		for _, m := range r.Members[1:] {
			if r.peers[m].vector.Covers(w.result.Dot) {
				copied = true
			}
		}
		switch {
		case copied:
			r.ack(now, w.rid, w.result, Replicated)
		case now-w.issued >= r.Cfg.Ack:
			r.ack(now, w.rid, w.result, Local)
		default:
			kept = append(kept, w)
		}
	}
	r.waiting = kept
}

// Receive handles one message.
func (r *Replica) Receive(now int64, m Message) {
	switch m.Kind {
	case Heartbeat, Push:
		if r.IsOwner() || m.From != r.Members[0] {
			return
		}
		r.heard, r.fallback = now, false
		if m.Kind == Push {
			r.State.Merge(m.Delta)
			r.send(Message{Kind: PushAck, To: m.From, Delta: Delta{Vector: r.State.Vector.Clone()}})
			return
		}
		// Repair: send the owner what it misses, fallback writes included.
		r.send(Message{Kind: HeartbeatReply, To: m.From, Sent: m.Sent, Delta: r.State.DeltaSince(m.Delta.Vector)})
	case HeartbeatReply, PushAck:
		p := r.peers[m.From]
		if !r.IsOwner() || p == nil {
			return
		}
		if m.Kind == HeartbeatReply {
			r.State.Merge(m.Delta)
			if m.Sent > p.fresh {
				p.fresh = m.Sent
			}
			// The replica may miss owner writes; send them now.
			r.send(Message{Kind: Push, To: m.From, Delta: r.State.DeltaSince(m.Delta.Vector)})
		}
		p.vector.Merge(m.Delta.Vector)
		r.release(now)
	}
}

// Clean reports whether a read on the owner is exact (section 5.4): every
// replica answered a heartbeat sent less than Suspect/2 ago, and the owner
// holds everything that replica reported. A replica that answered at time
// t cannot enter fallback before t+Suspect, and the answer carried every
// write it had made.
func (r *Replica) Clean(now int64) bool {
	if !r.IsOwner() {
		return false
	}
	for _, m := range sortedMembers(r.peers) {
		p := r.peers[m]
		if injected != CleanWithoutFresh && (p.fresh < 0 || now-p.fresh >= r.Cfg.Suspect/2) {
			return false
		}
		if !p.vector.LessOrEqual(r.State.Vector) {
			return false
		}
	}
	return true
}

// Read returns the zone state to serve and whether it is exact. A replica
// in fallback serves a degraded read; other replicas redirect.
func (r *Replica) Read(now int64) (*State, bool, error) {
	if r.IsOwner() {
		return r.State, r.Clean(now), nil
	}
	if r.fallback {
		return r.State, false, nil
	}
	return nil, false, ErrRedirect
}

// TakeOutbox returns and clears pending messages and ACKs.
func (r *Replica) TakeOutbox() ([]Message, []Ack) {
	m, a := r.Outbox, r.Acks
	r.Outbox, r.Acks = nil, nil
	return m, a
}
