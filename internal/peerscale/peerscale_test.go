package peerscale

import (
	"fmt"
	"math"
	"testing"
	"time"
)

type clock struct{ at time.Time }

func (c *clock) now() time.Time          { return c.at }
func (c *clock) advance(d time.Duration) { c.at = c.at.Add(d) }

// fleet is n peers that all know each other, with one clock.
func fleet(n int, c *clock) []*Peer {
	peers := make([]*Peer, n)
	var addrs []string
	for i := range peers {
		addrs = append(addrs, fmt.Sprint("http://m", i))
	}
	for i := range peers {
		peers[i] = New(Config{Self: addrs[i], Target: 50, Window: 10 * time.Second, BootTook: 20 * time.Second, Now: c.now})
		peers[i].Learn(addrs...)
	}
	return peers
}

// round is one gossip round: every peer asks its partners.
func round(peers []*Peer, n int) {
	by := map[string]*Peer{}
	for _, p := range peers {
		by[p.cfg.Self] = p
	}
	for _, p := range peers {
		for _, addr := range p.Partners(n) {
			p.Heard(by[addr].Hear(p.Hello()))
		}
	}
}

// live runs the fleet for seconds at the given loads, one gossip round every
// two seconds, starting what the peers say. It returns the machines started.
func live(peers []*Peer, c *clock, seconds int, load func(i int) float64) (started int) {
	for s := 0; s < seconds; s += 2 {
		for i, p := range peers {
			p.Observe(load(i), -1, 0)
		}
		round(peers, s/2)
		for _, p := range peers {
			for range p.Boots() {
				p.Started()
				started++
			}
		}
		c.advance(2 * time.Second)
	}
	return started
}

func TestAFleetAtRestDoesNothing(t *testing.T) {
	c := &clock{time.Unix(1_800_000_000, 0)}
	peers := fleet(16, c)
	if started := live(peers, c, 60, func(int) float64 { return 44 }); started != 0 {
		t.Fatalf("a fleet under its target started %d machines", started)
	}
	for _, p := range peers {
		if s := p.State(); s.Credit != 0 || len(p.Takers(10)) != 0 {
			t.Fatalf("a machine under its target holds credit or gives: %+v", s)
		}
	}
}

// Sixteen machines at 75 % of a target of 50 % need eight more between them.
// Each holds half a machine: they pool two by two and start eight.
func TestPooledCreditStartsWhatTheFleetNeeds(t *testing.T) {
	for _, n := range []int{2, 16, 64} {
		c := &clock{time.Unix(1_800_000_000, 0)}
		peers := fleet(n, c)
		started := live(peers, c, 28, func(int) float64 { return 75 })
		if started < n/2-1 || started > n/2 {
			t.Fatalf("%d machines at 75%% started %d machines, want %d", n, started, n/2)
		}
		// The machines on their way count as supply: nothing more starts
		// while they boot.
		if more := live(peers, c, 10, func(int) float64 { return 75 }); more != 0 {
			t.Fatalf("%d more machines started while %d were booting", more, started)
		}
	}
}

// Machines with room cancel the need of the others: the fleet has the
// capacity, it has to move load, not to grow. Each machine judges from the
// peers it heard, so a fleet exactly at its target may start one machine
// where the others would have started eight.
func TestRoomElsewhereStartsAlmostNothing(t *testing.T) {
	c := &clock{time.Unix(1_800_000_000, 0)}
	peers := fleet(16, c)
	started := live(peers, c, 40, func(i int) float64 { return []float64{75, 25}[i%2] })
	if started > 1 {
		t.Fatalf("a fleet at its target on average started %d machines", started)
	}
	// With real room, nothing: eight machines at 75 % and eight at 15 %.
	c = &clock{time.Unix(1_800_000_000, 0)}
	peers = fleet(16, c)
	if started := live(peers, c, 40, func(i int) float64 { return []float64{75, 15}[i%2] }); started != 0 {
		t.Fatalf("a fleet under its target on average started %d machines", started)
	}
	live(peers, c, 2, func(i int) float64 { return []float64{75, 25}[i%2] })
	hot, cool := peers[0], peers[1]
	if takers := hot.Takers(10); len(takers) != 8 {
		t.Fatalf("the hot machine sees %d takers, want the 8 cool ones", len(takers))
	}
	if len(cool.Takers(10)) != 0 {
		t.Fatal("a machine under its target offers its vnodes")
	}
}

// A machine alone over its target needs what its own load needs, at once
// when that is a whole machine.
func TestASaturatedMachineStartsOneMachineAfterAWindow(t *testing.T) {
	c := &clock{time.Unix(1_800_000_000, 0)}
	p := New(Config{Self: "http://m0", Target: 50, Window: 10 * time.Second, BootTook: 20 * time.Second, Now: c.now})
	p.Observe(100, -1, 0)
	if p.Boots() != 0 {
		t.Fatal("a burst started a machine")
	}
	c.advance(9 * time.Second)
	p.Observe(100, -1, 0)
	if p.Boots() != 0 {
		t.Fatal("a machine started before a whole window over the target")
	}
	c.advance(time.Second)
	p.Observe(100, -1, 0)
	if p.Boots() != 1 {
		t.Fatalf("a machine at twice its target starts %d machines, want 1", p.Boots())
	}
	p.Started()
	if p.Boots() != 0 || p.Hello().Starting != 1 {
		t.Fatal("the machine it is starting does not count as supply")
	}
	// A load that falls back clears the clock of the window.
	p.Observe(40, -1, 0)
	p.Observe(100, -1, 0)
	if p.Boots() != 0 {
		t.Fatal("the window did not start again")
	}
}

// A machine looks ahead by the growth of its own writes over the time a
// start takes, and never beyond a doubling.
func TestAMachineLooksAheadByItsOwnGrowth(t *testing.T) {
	c := &clock{time.Unix(1_800_000_000, 0)}
	p := New(Config{Self: "http://m0", Target: 50, Window: 10 * time.Second, BootTook: 20 * time.Second, Now: c.now})
	p.Observe(40, 1000, 0)
	c.advance(10 * time.Second)
	p.Observe(40, 1100, 0) // 1 % a second, for 30 s of lead: 30 % more
	if s := p.State(); math.Abs(s.Ahead-52) > 0.01 || s.Hot != 0 || s.Credit <= 0 {
		t.Fatalf("ahead %+v, want 52 and a credit", s)
	}
	c.advance(10 * time.Second)
	p.Observe(40, 4000, 0)
	if s := p.State(); s.Ahead != 80 {
		t.Fatalf("a spike looks %v ahead, want no more than twice the load", s.Ahead)
	}
	c.advance(10 * time.Second)
	p.Observe(40, 3000, 0)
	if s := p.State(); s.Ahead != 40 {
		t.Fatalf("writes that fall look %v ahead", s.Ahead)
	}
}

// The same rule on both sides: the giver offers only where the taker would
// admit, and the taker admits with what it carries when asked.
func TestGiveAndTakeAgree(t *testing.T) {
	c := &clock{time.Unix(1_800_000_000, 0)}
	peers := fleet(3, c)
	giver, cool, warm := peers[0], peers[1], peers[2]
	giver.Observe(80, -1, 0)
	cool.Observe(20, -1, 0)
	warm.Observe(45, -1, 0)
	round(peers, 0)
	// Half a vnode is 20 % of a machine. The cool one ends at 40, under the
	// target. The warm one would end at 65, over the target and hotter than
	// the giver at 60.
	if takers := giver.Takers(20); len(takers) != 1 || takers[0] != cool.cfg.Self {
		t.Fatalf("takers %v, want the cool machine alone", takers)
	}
	if warm.Take(giver.cfg.Self, 80, 20) {
		t.Fatal("a machine admitted a half that leaves it over its target and hotter than the giver")
	}
	if !cool.Take(giver.cfg.Self, 80, 20) {
		t.Fatal("the cool machine refused")
	}
	giver.Gave(cool.cfg.Self, 20)
	if giver.Load() != 60 || cool.Load() != 40 {
		t.Fatalf("projected loads %v and %v, want 60 and 40", giver.Load(), cool.Load())
	}
	// What is on its way counts: a second half of 20 would leave the cool
	// machine at 60, over the target and hotter than the giver at 40.
	if cool.Take(giver.cfg.Self, 60, 20) {
		t.Fatal("the half on its way was not counted")
	}
	if !cool.Take(giver.cfg.Self, 60, 5) {
		t.Fatal("a half that fits under the target was refused")
	}
	// Once the CPU shows the move, the promise is forgotten.
	c.advance(21 * time.Second)
	giver.Observe(60, -1, 0)
	if giver.Load() != 60 {
		t.Fatalf("the half was counted twice: %v", giver.Load())
	}
}

// A machine keeps a bounded number of peers per XOR distance and asks one
// per distance each round: log N, however large the fleet.
func TestAMachineKnowsAndAsksLogNPeers(t *testing.T) {
	c := &clock{time.Unix(1_800_000_000, 0)}
	p := New(Config{Self: "http://m0", Target: 50, Window: 10 * time.Second, BootTook: 20 * time.Second, Now: c.now})
	for i := 1; i <= 10000; i++ {
		p.Learn(fmt.Sprint("http://m", i))
	}
	if known, asked := p.Known(), len(p.Partners(0)); known > 14*perBucket || asked < 10 || asked > 16 {
		t.Fatalf("of 10 000 machines it keeps %d and asks %d a round", known, asked)
	}
	// Its hello names the peers it heard last, so a newcomer spreads.
	p.Heard(Message{From: "http://new", Load: 10})
	if hello := p.Hello(); len(hello.Peers) != 1 || hello.Peers[0] != "http://new" {
		t.Fatalf("hello names %v", hello.Peers)
	}
	p.Forget("http://new")
	if len(p.Hello().Peers) != 0 {
		t.Fatal("a peer that does not answer is still named")
	}
}

// A machine keeps its seat for the hottest machine it heard of over the
// target, for one window at most, before it takes a cooler one.
func TestASeatGoesToTheHottestFirst(t *testing.T) {
	c := &clock{time.Unix(1_800_000_000, 0)}
	peers := fleet(3, c)
	taker, warm, hot := peers[0], peers[1], peers[2]
	taker.Observe(10, -1, 0)
	warm.Observe(70, -1, 0)
	hot.Observe(80, -1, 0)
	round(peers, 0)
	if taker.Take(warm.cfg.Self, 70, 10) {
		t.Fatal("a seat went to a machine cooler than one that waits")
	}
	if !taker.Take(hot.cfg.Self, 80, 10) {
		t.Fatal("the hottest machine was refused")
	}
	// The hottest gave half a vnode: no longer hotter than the warm one,
	// which is next.
	if !taker.Take(warm.cfg.Self, 70, 10) {
		t.Fatal("the warm machine was refused once the hottest was served")
	}
	// A hotter machine that does not come holds a seat for a window, no more.
	c2 := &clock{time.Unix(1_800_000_000, 0)}
	peers = fleet(3, c2)
	taker, warm, hot = peers[0], peers[1], peers[2]
	taker.Observe(10, -1, 0)
	warm.Observe(70, -1, 0)
	hot.Observe(95, -1, 0)
	round(peers, 0)
	if taker.Take(warm.cfg.Self, 70, 10) {
		t.Fatal("no seat was kept")
	}
	c2.advance(5 * time.Second)
	if taker.Take(warm.cfg.Self, 70, 10) {
		t.Fatal("the seat was released before a window")
	}
	c2.advance(5 * time.Second)
	round(peers, 1) // the hot machine is still heard, still over the target
	if !taker.Take(warm.cfg.Self, 70, 10) {
		t.Fatal("a seat was kept longer than a window for a machine that did not come")
	}
}
