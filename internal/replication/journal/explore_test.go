package journal

import (
	"flag"
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/replication/model"
)

var journalSeed = flag.Int64("journal-seed", -1, "single exploration seed; -1 explores all seeds")

// cluster is the test transport: a queue of append requests and replies with
// loss, duplication, reordering, partitions and process crashes. The bounded
// model's oracle (model.Check) checks the abstract state after every event.
type cluster struct {
	disks     [Members]*Disk
	nodes     [Members]*Node // nil while crashed
	cut       [Members]bool  // link between the primary and member i is down
	queue     []msg
	committed []Entry // longest committed prefix observed so far
	commits   []model.Commitment
	acks      []model.Ack
	acked     map[string]Receipt
	asked     map[int]bool
	ids       map[entryID]int
	replayed  [Members]uint64 // Applied when the state was last replayed
	err       error
}

type entryID struct {
	term, index uint64
	digest      [32]byte
}

type msg struct {
	to  int
	req *AppendRequest
	rep *AppendReply
}

func newCluster() *cluster {
	c := &cluster{acked: map[string]Receipt{}, asked: map[int]bool{}, ids: map[entryID]int{}}
	for i := range c.disks {
		c.disks[i] = &Disk{}
		c.nodes[i] = Open(i, c.disks[i])
	}
	return c
}

func cmd(i int) Command {
	return Command{RequestID: fmt.Sprintf("r%d", i), Zone: Zone{"c", fmt.Sprintf("z%d", i%3)},
		Key: fmt.Sprintf("k%d", i%4), Delete: i%5 == 4, Value: fmt.Sprintf("v%d", i)}
}

func isPrefix(a, b []Entry) bool { return len(a) <= len(b) && slices.Equal(a, b[:len(a)]) }

func (c *cluster) copies(p []Entry) (out [4]bool) {
	for i, d := range c.disks {
		out[i] = isPrefix(p, d.Log)
	}
	return
}

func (c *cluster) mapLog(l []Entry) []model.Entry {
	out := make([]model.Entry, len(l))
	for i, e := range l {
		k := entryID{e.Term, e.Index, e.Digest}
		if _, ok := c.ids[k]; !ok {
			c.ids[k] = len(c.ids) + 1
		}
		out[i] = model.Entry{Term: int(e.Term), ID: c.ids[k], Kind: model.Write}
	}
	return out
}

func (c *cluster) propose(i int) {
	if c.nodes[0] == nil {
		return
	}
	c.asked[i] = true
	r, done, err := c.nodes[0].Propose(cmd(i))
	if err != nil {
		c.err = fmt.Errorf("propose r%d: %v", i, err)
	}
	if !done {
		return
	}
	id := cmd(i).RequestID
	if prev, ok := c.acked[id]; ok && prev != r {
		c.err = fmt.Errorf("REP-4: %s acknowledged twice with different receipts", id)
	}
	c.acked[id] = r
	l := c.disks[0].Log[:r.Index]
	c.acks = append(c.acks, model.Ack{Index: int(r.Index), Entry: c.mapLog(l)[r.Index-1], Copies: c.copies(l)})
}

func (c *cluster) replicate(to int) {
	if c.nodes[0] == nil {
		return
	}
	if req, ok := c.nodes[0].Append(to); ok {
		c.queue = append(c.queue, msg{to: to, req: &req})
	}
}

func (c *cluster) deliver(i int) {
	m := c.queue[i]
	c.queue = slices.Delete(c.queue, i, i+1)
	if m.req != nil && !c.cut[m.to] && c.nodes[m.to] != nil {
		rep := c.nodes[m.to].HandleAppend(*m.req)
		c.queue = append(c.queue, msg{to: 0, rep: &rep})
	}
	if m.rep != nil && !c.cut[m.rep.From] && c.nodes[0] != nil {
		c.nodes[0].HandleReply(*m.rep)
	}
}

func (c *cluster) step(r *rand.Rand) string {
	if len(c.queue) > 0 && r.Intn(2) == 0 {
		i := r.Intn(len(c.queue))
		switch r.Intn(8) {
		case 0:
			c.queue = slices.Delete(c.queue, i, i+1)
			return fmt.Sprintf("drop(%d)", i)
		case 1:
			if len(c.queue) < 64 {
				c.queue = append(c.queue, c.queue[i])
			}
			return fmt.Sprintf("duplicate(%d)", i)
		}
		c.deliver(i)
		return fmt.Sprintf("deliver(%d)", i)
	}
	a, b := r.Intn(Members), 1+r.Intn(Members-1)
	switch k := r.Intn(11); k {
	case 0, 1:
		i := r.Intn(16)
		c.propose(i)
		return fmt.Sprintf("propose(r%d)", i)
	case 2:
		if c.nodes[0] != nil {
			c.nodes[0].Persist()
		}
		return "persist"
	case 3, 4:
		c.replicate(b)
		return fmt.Sprintf("replicate(%d)", b)
	case 5, 6:
		if c.nodes[a] != nil {
			c.nodes[a].Apply()
		}
		return fmt.Sprintf("apply(%d)", a)
	case 7:
		c.nodes[a] = nil
		return fmt.Sprintf("crash(%d)", a)
	case 8:
		if c.nodes[a] == nil {
			c.nodes[a] = Open(a, c.disks[a])
		}
		return fmt.Sprintf("restart(%d)", a)
	case 9:
		c.cut[b] = true
		return fmt.Sprintf("partition(0,%d)", b)
	default:
		c.cut[b] = false
		return fmt.Sprintf("heal(0,%d)", b)
	}
}

// check observes the committed prefix, then runs the model's REP-1..REP-6
// oracle on the mapped state and the journal's own exact-replay checks.
func (c *cluster) check() error {
	if c.err != nil {
		return c.err
	}
	p := c.disks[0]
	cur := p.Log[:p.Commit]
	if !isPrefix(c.committed, cur) {
		return fmt.Errorf("REP-2: committed prefix rewritten")
	}
	if len(cur) > len(c.committed) {
		c.committed = slices.Clone(cur)
		c.commits = append(c.commits, model.Commitment{Term: int(p.Term), LatestElection: 1,
			Copies: c.copies(cur), Voters: [4]bool{true, true, true}, Prefix: c.mapLog(cur)})
	}
	m := model.New(model.NoFault)
	for i, d := range c.disks {
		n := &m.Nodes[i]
		n.Term, n.Log, n.Applied, n.Up = int(d.Term), c.mapLog(d.Log), int(d.State.Applied), c.nodes[i] != nil
		n.Leader = i == 0 && c.nodes[0] != nil && c.nodes[0].serving()
	}
	m.Elected[1] = 0
	m.Committed = c.mapLog(c.committed)
	m.History, m.Commits, m.ACKs = m.Committed, c.commits, c.acks
	if err := m.Check(); err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, e := range c.committed {
		if seen[e.Cmd.RequestID] {
			return fmt.Errorf("REP-4: %s committed twice", e.Cmd.RequestID)
		}
		seen[e.Cmd.RequestID] = true
	}
	for i, d := range c.disks {
		if !isPrefix(d.Log[:d.Commit], c.committed) || d.State.Applied > d.Commit {
			return fmt.Errorf("REP-4: member %d commit/applied beyond the committed prefix", i)
		}
		if d.State.Applied != c.replayed[i] {
			if !reflect.DeepEqual(d.State, Replay(d.Log[:d.State.Applied])) {
				return fmt.Errorf("REP-4: member %d state differs from exact replay", i)
			}
			c.replayed[i] = d.State.Applied
		}
		for id, r := range c.acked {
			if got, ok := d.State.Receipts[id]; d.State.Applied >= r.Index && (!ok || got != r) {
				return fmt.Errorf("REP-1: member %d lost acknowledged %s", i, id)
			}
		}
	}
	return nil
}

// settle heals and restarts everything, retries every request, and checks
// that the three members converge to one exact state holding every ACK.
func (c *cluster) settle() error {
	c.cut = [Members]bool{}
	for i := range c.nodes {
		if c.nodes[i] == nil {
			c.nodes[i] = Open(i, c.disks[i])
		}
	}
	for round := 0; round < 8; round++ {
		for i := range c.asked {
			c.propose(i)
		}
		c.nodes[0].Persist()
		for to := 1; to < Members; to++ {
			c.replicate(to)
		}
		for len(c.queue) > 0 {
			c.deliver(0)
		}
		for _, n := range c.nodes {
			n.Apply()
		}
		if err := c.check(); err != nil {
			return err
		}
	}
	if len(c.acked) != len(c.asked) {
		return fmt.Errorf("liveness: %d of %d requests acknowledged after healing", len(c.acked), len(c.asked))
	}
	for i, d := range c.disks {
		if !reflect.DeepEqual(d.State, c.disks[0].State) || d.State.Applied != uint64(len(c.committed)) {
			return fmt.Errorf("member %d did not converge", i)
		}
	}
	return nil
}

func explore(seed int64, steps int) error {
	r := rand.New(rand.NewSource(seed))
	c := newCluster()
	var trace []string
	fail := func(err error) error {
		return fmt.Errorf("seed=%d: %v\ntrace:\n%s", seed, err, strings.Join(trace, "\n"))
	}
	for range steps {
		trace = append(trace, c.step(r))
		if err := c.check(); err != nil {
			return fail(err)
		}
	}
	if err := c.settle(); err != nil {
		return fail(err)
	}
	return nil
}

func TestExplore(t *testing.T) {
	start := time.Now()
	first, last := int64(0), int64(1000)
	if *journalSeed >= 0 {
		first, last = *journalSeed, *journalSeed+1
	}
	for seed := first; seed < last; seed++ {
		if time.Since(start) > 50*time.Second {
			t.Fatalf("time budget exceeded after %d seeds", seed)
		}
		if err := explore(seed, 300); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("%d seeds x 300 events in %s", last-first, time.Since(start))
}
