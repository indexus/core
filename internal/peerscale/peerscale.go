// Package peerscale is the scale-out of a fleet with no provisioner
// (PEER-SCALE, docs/design/peer-scale-out.md). Every machine runs one Peer
// and the same three acts, on what it measures itself and on what the peers
// it gossips with told it:
//
//	gossip   it exchanges, with one peer per XOR bucket, its load and the
//	         machines it is starting
//	give     over its target, it offers half of a vnode to the coolest
//	         machine it heard of, which admits with what it carries then
//	divide   it counts what the fleet needs for each machine, pools what is
//	         less than a machine's worth with its peers, and starts a
//	         machine when it holds a whole one
//
// A Peer decides and remembers; it calls nobody. Its owner measures the
// machine, carries the messages and starts what the Peer says.
package peerscale

import (
	"crypto/sha256"
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
	"sync"
	"time"
)

// Config is what a machine knows of itself before it measures anything.
type Config struct {
	// Self is the address its peers reach it at.
	Self string
	// Target is the CPU the machine should not exceed, in percent.
	Target float64
	// Window is how long a load must have been seen to count: the window
	// over which the machine measures its CPU.
	Window time.Duration
	// BootTook is how long this machine took to start. A machine it starts
	// is expected to take as long, and then as long to join as the last
	// vnode this machine saw join (Observe).
	BootTook time.Duration
	// Now is the clock; nil is time.Now.
	Now func() time.Time
}

// Message is what two peers tell each other in one exchange. The asker sends
// one, the answerer returns one.
type Message struct {
	From string `json:"from"`
	// Load is the CPU the machine will carry once what it gives and takes
	// has moved, in percent.
	Load float64 `json:"load"`
	// Starting is the machines it is starting.
	Starting int `json:"starting"`
	// Credit is the part of a machine it holds, when less than one.
	Credit float64 `json:"credit"`
	// Peers is a few machines it knows, so that a newcomer is heard of.
	Peers []string `json:"peers,omitempty"`
	// Moved is set by the answerer: the credit it took from the asker, or
	// with a minus sign the credit it handed to it.
	Moved float64 `json:"moved,omitempty"`
}

// perBucket bounds the peers kept for one XOR distance: a machine knows
// O(log N) peers however large the fleet.
const perBucket = 8

// known is a peer as it was last heard.
type known struct {
	addr     string
	load     float64
	starting int
	at       time.Time // zero: named by another peer, never heard
}

// due is an amount that counts until a moment.
type due struct {
	until  time.Time
	amount float64
}

// Peer is one machine of the fleet.
type Peer struct {
	cfg Config
	id  uint64

	mu      sync.Mutex
	buckets [65][]known
	load    float64 // CPU measured, percent
	writes  []sample
	hot     time.Time // since when it is over its target, looking ahead; zero: it is not
	join    time.Duration
	out, in []due // halves it gave and took, not yet in its CPU
	kids    []due // machines it is starting, each with the part its own load paid for
	given   []due // credit handed to a peer
	held    []due // credit received from peers
	// saving is the hotter machines a seat was kept for, since when.
	saving map[string]time.Time
}

type sample struct {
	at    time.Time
	value float64
}

// New is the peer of a machine. Target and Window must be positive.
func New(cfg Config) *Peer {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Peer{cfg: cfg, id: identity(cfg.Self), saving: map[string]time.Time{}}
}

func identity(addr string) uint64 {
	sum := sha256.Sum256([]byte(addr))
	return binary.BigEndian.Uint64(sum[:8])
}

// Observe records what the machine measures: its CPU in percent over the
// window, the writes it applies per second (negative: unknown), and how long
// the last join it received took (zero: none seen).
func (p *Peer) Observe(cpu, writes float64, joinTook time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.cfg.Now()
	p.load = cpu
	if joinTook > 0 {
		p.join = joinTook
	}
	if writes >= 0 {
		p.writes = append(p.writes, sample{now, writes})
	}
	for len(p.writes) > 1 && now.Sub(p.writes[1].at) >= p.cfg.Window {
		p.writes = p.writes[1:] // keep one sample a window old, none older
	}
	if p.aheadLocked(now) > p.cfg.Target {
		if p.hot.IsZero() {
			p.hot = now
		}
	} else {
		p.hot = time.Time{}
	}
}

// Load is the CPU the machine will carry once what it gives and takes has
// moved, in percent.
func (p *Peer) Load() float64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.projectedLocked(p.cfg.Now())
}

func (p *Peer) projectedLocked(now time.Time) float64 {
	p.out, p.in = current(p.out, now), current(p.in, now)
	return max(0, p.load-total(p.out)+total(p.in))
}

func current(list []due, now time.Time) []due {
	return slices.DeleteFunc(list, func(d due) bool { return !d.until.After(now) })
}

func total(list []due) float64 {
	sum := 0.0
	for _, d := range list {
		sum += d.amount
	}
	return sum
}

// lead is how long a machine started now takes to carry load: its boot, the
// window before its peers count it, and a join.
func (p *Peer) lead() time.Duration { return p.cfg.BootTook + p.cfg.Window + p.join }

// aheadLocked is the load expected when a machine started now can carry
// some: the projected load and the growth of its own writes over the last
// window, kept up for the lead. Never more than twice the load.
func (p *Peer) aheadLocked(now time.Time) float64 {
	load := p.projectedLocked(now)
	if len(p.writes) < 2 {
		return load
	}
	first, last := p.writes[0], p.writes[len(p.writes)-1]
	span := last.at.Sub(first.at)
	if span < p.cfg.Window/2 || first.value <= 0 {
		return load
	}
	growth := max(0, last.value/first.value-1) / span.Seconds()
	return load * (1 + min(1, growth*p.lead().Seconds()))
}

// moves is how long a half given or taken stays out of the measured CPU: a
// join, and the window that then measures it.
func (p *Peer) moves() time.Duration {
	return max(p.join, p.cfg.Window) + p.cfg.Window
}

// Partners is the peers to exchange with in round: one per XOR distance it
// knows peers at, each in turn.
func (p *Peer) Partners(round int) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, bucket := range p.buckets {
		if len(bucket) > 0 {
			out = append(out, bucket[round%len(bucket)].addr)
		}
	}
	return out
}

// Learn names machines the peer may exchange with: its first contacts.
func (p *Peer) Learn(addrs ...string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, addr := range addrs {
		p.knowLocked(addr)
	}
}

// Known is how many peers it can exchange with.
func (p *Peer) Known() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, bucket := range p.buckets {
		n += len(bucket)
	}
	return n
}

// knowLocked is the entry of addr, added if its bucket has room or a peer
// that was never heard to replace. Nil for itself and for a full bucket.
func (p *Peer) knowLocked(addr string) *known {
	if addr == "" || addr == p.cfg.Self {
		return nil
	}
	b := &p.buckets[bits.LeadingZeros64(p.id^identity(addr))]
	for i := range *b {
		if (*b)[i].addr == addr {
			return &(*b)[i]
		}
	}
	if len(*b) < perBucket {
		*b = append(*b, known{addr: addr})
		return &(*b)[len(*b)-1]
	}
	oldest := 0
	for i := range *b {
		if (*b)[i].at.Before((*b)[oldest].at) {
			oldest = i
		}
	}
	// A peer silent for longer than a start takes gives its place.
	if p.cfg.Now().Sub((*b)[oldest].at) > p.lead() {
		(*b)[oldest] = known{addr: addr}
		return &(*b)[oldest]
	}
	return nil
}

// Forget drops a peer that does not answer.
func (p *Peer) Forget(addr string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	b := &p.buckets[bits.LeadingZeros64(p.id^identity(addr))]
	*b = slices.DeleteFunc(*b, func(k known) bool { return k.addr == addr })
}

// Hello is what the peer tells the partner it asks.
func (p *Peer) Hello() Message {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.messageLocked(p.cfg.Now())
}

func (p *Peer) messageLocked(now time.Time) Message {
	m := Message{From: p.cfg.Self, Load: p.projectedLocked(now), Starting: p.startingLocked(now)}
	if c := p.creditLocked(now); c < 1 {
		m.Credit = c
	}
	// The peers heard last: a newcomer is named within a round of its hello.
	var heard []known
	for _, bucket := range p.buckets {
		for _, k := range bucket {
			if !k.at.IsZero() {
				heard = append(heard, k)
			}
		}
	}
	slices.SortFunc(heard, func(a, b known) int { return b.at.Compare(a.at) })
	for _, k := range heard[:min(len(heard), perBucket)] {
		m.Peers = append(m.Peers, k.addr)
	}
	return m
}

// Hear takes the message of an asker and returns the answer. Two peers that
// each hold less than a machine's worth pool it at the one that holds more,
// for the time a start takes.
func (p *Peer) Hear(asker Message) Message {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.cfg.Now()
	p.heardLocked(asker, now)
	answer := p.messageLocked(now)
	mine := answer.Credit
	if asker.Credit > 0 && asker.Credit < 1 && mine > 0 && mine < 1 {
		until := now.Add(p.lead())
		if asker.Credit < mine || asker.Credit == mine && identity(asker.From) < p.id {
			p.held = append(p.held, due{until, asker.Credit})
			answer.Moved = asker.Credit
		} else {
			p.given = append(p.given, due{until, mine})
			answer.Moved = -mine
		}
	}
	return answer
}

// Heard takes the answer to its hello.
func (p *Peer) Heard(answer Message) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.cfg.Now()
	p.heardLocked(answer, now)
	until := now.Add(p.lead())
	switch {
	case answer.Moved > 0:
		p.given = append(p.given, due{until, answer.Moved})
	case answer.Moved < 0:
		p.held = append(p.held, due{until, -answer.Moved})
	}
}

func (p *Peer) heardLocked(m Message, now time.Time) {
	if k := p.knowLocked(m.From); k != nil {
		k.load, k.starting, k.at = m.Load, m.Starting, now
	}
	for _, addr := range m.Peers {
		p.knowLocked(addr)
	}
}

func (p *Peer) startingLocked(now time.Time) int {
	p.kids = current(p.kids, now)
	return len(p.kids)
}

// creditLocked is the part of the machines the fleet lacks that this peer
// holds. It is what the fleet needs for each machine, as this one sees it:
// its own load and those it heard within a window, over itself, them and
// the machines they are starting. Never more than its own load needs. Less
// what it handed to a peer, plus what peers handed to it: a machine that sees
// room around it cancels what it was handed.
func (p *Peer) creditLocked(now time.Time) float64 {
	load, ahead := p.projectedLocked(now), p.aheadLocked(now)
	if load <= 0 {
		return 0
	}
	starting := p.startingLocked(now)
	loads, machines, silent := load, 1+starting, 0
	for _, bucket := range p.buckets {
		for _, k := range bucket {
			if !k.at.IsZero() && now.Sub(k.at) <= p.cfg.Window {
				loads += k.load
				machines += 1 + k.starting
			} else {
				silent++
			}
		}
	}
	if machines == 1+starting && silent > 0 {
		return 0 // it knows peers and has heard none yet: it cannot say what the fleet needs
	}
	fleet := loads*(ahead/load)/p.cfg.Target/float64(machines) - 1
	// A machine it starts spends a machine of credit: what peers handed to
	// it first (Started), its own for the rest.
	own := min(ahead/p.cfg.Target-1-total(p.kids), fleet)
	p.given, p.held = current(p.given, now), current(p.held, now)
	return max(0, own-total(p.given)+total(p.held))
}

// Boots is how many machines to start now: the whole machines of credit it
// holds, once it has been over its target for a window. A burst starts
// nothing. The caller reports each machine it did start with Started.
func (p *Peer) Boots() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.cfg.Now()
	if p.hot.IsZero() || now.Sub(p.hot) < p.cfg.Window {
		return 0
	}
	return int(math.Floor(p.creditLocked(now) + 1e-9))
}

// Started records a machine the peer started: it counts as supply until it
// can carry load, and spends one machine of credit, pooled credit first.
func (p *Peer) Started() {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.cfg.Now()
	p.held = current(p.held, now)
	left := 1.0
	for i := range p.held {
		spent := min(left, p.held[i].amount)
		p.held[i].amount -= spent
		left -= spent
	}
	p.kids = append(p.kids, due{now.Add(p.lead()), left})
}

// Takers is the machines to offer half a vnode to, the coolest first: those
// heard within a window that would end under the target, or cooler than
// this machine, with the half. half is in percent of a machine. None when
// the machine is not over its target.
func (p *Peer) Takers(half float64) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.cfg.Now()
	load := p.projectedLocked(now)
	if load <= p.cfg.Target {
		return nil
	}
	return p.coolestLocked(now, func(k known) bool { return fits(k.load, load, half, p.cfg.Target) })
}

// Roomy is the machines heard within a window that are under the target,
// the coolest first: where a vnode that must split for its own sake goes.
func (p *Peer) Roomy() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.coolestLocked(p.cfg.Now(), func(k known) bool { return k.load < p.cfg.Target })
}

func (p *Peer) coolestLocked(now time.Time, ok func(known) bool) []string {
	var fit []known
	for _, bucket := range p.buckets {
		for _, k := range bucket {
			if !k.at.IsZero() && now.Sub(k.at) <= p.cfg.Window && ok(k) {
				fit = append(fit, k)
			}
		}
	}
	slices.SortFunc(fit, func(a, b known) int {
		if a.load != b.load {
			return int(math.Copysign(1, a.load-b.load))
		}
		return int(identity(a.addr)>>1) - int(identity(b.addr)>>1)
	})
	out := make([]string, len(fit))
	for i, k := range fit {
		out[i] = k.addr
	}
	return out
}

// fits reports that a taker at taker percent may take half from a giver at
// giver percent: it ends under the target, or no hotter than the giver.
func fits(taker, giver, half, target float64) bool {
	return taker+half <= max(giver-half, target)
}

// Gave records that a taker accepted half a vnode: the half leaves the
// projected load at once, the measured CPU as the zones move.
func (p *Peer) Gave(taker string, half float64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.cfg.Now()
	p.out = append(p.out, due{now.Add(p.moves()), half})
	if k := p.knowLocked(taker); k != nil {
		k.load += half // until it says so itself
	}
}

// Take admits half a vnode from the giver at addr, at load percent, or
// refuses. It refuses what would leave it over its target and hotter than
// the giver, with what this machine carries now, as Takers does. And it
// keeps its seat for a hotter machine it heard of over the target, for one
// window at most: a seat goes to the machine that needs it most, not to the
// one that asks first. Two machines over the target that each wait for a
// seat would otherwise take turns by chance, the hottest no sooner than the
// others (aws-rem85-simple16k-1130-214914: its hottest vnode waited 93 s).
func (p *Peer) Take(addr string, load, half float64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.cfg.Now()
	if !fits(p.projectedLocked(now), load, half, p.cfg.Target) {
		return false
	}
	for _, bucket := range p.buckets {
		for _, k := range bucket {
			if k.addr == addr || k.at.IsZero() || now.Sub(k.at) > p.cfg.Window || k.load <= max(load, p.cfg.Target) {
				continue
			}
			if since, ok := p.saving[k.addr]; !ok {
				p.saving[k.addr] = now
				return false
			} else if now.Sub(since) < p.cfg.Window {
				return false
			}
		}
	}
	delete(p.saving, addr)
	p.in = append(p.in, due{now.Add(p.moves()), half})
	if k := p.knowLocked(addr); k != nil {
		k.load -= half // until it says so itself
	}
	return true
}

// Untake gives back a half admitted by Take that did not come.
func (p *Peer) Untake(half float64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := len(p.in) - 1; i >= 0; i-- {
		if p.in[i].amount == half {
			p.in = slices.Delete(p.in, i, i+1)
			return
		}
	}
}

// State is the peer as its owner logs it.
type State struct {
	Load, Ahead, Credit float64
	Starting, Known     int
	Hot                 time.Duration
}

func (p *Peer) State() State {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.cfg.Now()
	s := State{Load: p.projectedLocked(now), Ahead: p.aheadLocked(now), Credit: p.creditLocked(now), Starting: p.startingLocked(now)}
	for _, bucket := range p.buckets {
		s.Known += len(bucket)
	}
	if !p.hot.IsZero() {
		s.Hot = now.Sub(p.hot)
	}
	return s
}
