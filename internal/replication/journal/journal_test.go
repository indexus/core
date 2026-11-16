package journal

import (
	"errors"
	"testing"
)

// roundTrip replicates to member to and returns the reply to the primary.
func roundTrip(t *testing.T, p, r *Node, to int) AppendReply {
	t.Helper()
	req, ok := p.Append(to)
	if !ok {
		t.Fatal("primary cannot build an append")
	}
	rep := r.HandleAppend(req)
	p.HandleReply(rep)
	return rep
}

func group() ([Members]*Disk, [Members]*Node) {
	var d [Members]*Disk
	var n [Members]*Node
	for i := range d {
		d[i] = &Disk{}
		n[i] = Open(i, d[i])
	}
	return d, n
}

// Crash all three members at each boundary of the proposal's life, reopen
// them, retry the same request and check one exact effect (REP-1, REP-4).
func TestCutBoundaries(t *testing.T) {
	const (
		proposed = iota
		persisted
		replicated // durable on a majority, reply lost
		committed  // reply delivered, not applied
		applied    // applied on the primary, ACK not yet seen
	)
	c := cmd(1)
	for cut := proposed; cut <= applied; cut++ {
		disks, n := group()
		n[0].Propose(c)
		if cut >= persisted {
			n[0].Persist()
		}
		if cut >= replicated {
			req, _ := n[0].Append(1)
			rep := n[1].HandleAppend(req)
			if cut >= committed {
				n[0].HandleReply(rep)
			}
		}
		if cut >= applied {
			n[0].Apply()
		}
		if _, ok := n[0].Get(c.Zone, c.Key); ok != (cut >= applied) {
			t.Fatalf("cut %d: visible=%v before restart", cut, ok)
		}
		for i := range n {
			n[i] = Open(i, disks[i])
		}
		if got, want := len(disks[0].Log), map[bool]int{false: 0, true: 1}[cut >= persisted]; got != want {
			t.Fatalf("cut %d: primary log has %d entries after reopen, want %d", cut, got, want)
		}
		if _, ok := n[0].Get(c.Zone, c.Key); ok != (cut >= committed) {
			t.Fatalf("cut %d: visible=%v after reopen (recovery must apply committed entries only)", cut, ok)
		}
		var r Receipt
		for try, done := 0, false; !done; try++ {
			if try == 3 {
				t.Fatalf("cut %d: retry not acknowledged with a healthy majority", cut)
			}
			var err error
			if r, done, err = n[0].Propose(c); err != nil {
				t.Fatal(err)
			}
			n[0].Persist()
			roundTrip(t, n[0], n[2], 2)
			n[0].Apply()
		}
		if len(disks[0].Log) != 1 || r.Index != 1 || r.Seq != 1 || disks[0].State.Seq[c.Zone] != 1 {
			t.Fatalf("cut %d: retry produced a second effect: log=%d receipt=%+v", cut, len(disks[0].Log), r)
		}
	}
}

// A primary without a reachable replica never acknowledges (partition 1/2);
// one replica is enough to make progress.
func TestMajorityRequired(t *testing.T) {
	_, n := group()
	c := cmd(2)
	n[0].Propose(c)
	n[0].Persist()
	n[0].HandleReply(AppendReply{From: Members, Term: 1, Match: 1, OK: true}) // not a member
	n[0].HandleReply(AppendReply{From: 1, Term: 1, Match: 1})                 // refused
	if _, ok := n[0].Append(0); ok {
		t.Fatal("primary replicates to itself")
	}
	n[0].Apply()
	if _, done, _ := n[0].Propose(c); done {
		t.Fatal("ACK with a single durable copy")
	}
	if _, ok := n[0].Get(c.Zone, c.Key); ok {
		t.Fatal("uncommitted proposal is visible")
	}
	roundTrip(t, n[0], n[1], 1)
	n[0].Apply()
	if _, done, _ := n[0].Propose(c); !done {
		t.Fatal("no ACK with two durable copies")
	}
}

func TestStaleTermRefused(t *testing.T) {
	d, n := group()
	d[1].Term = 2
	n[0].Propose(cmd(3))
	n[0].Persist()
	if rep := roundTrip(t, n[0], n[1], 1); rep.OK || len(d[1].Log) != 0 {
		t.Fatal("replica accepted an append from an older term")
	}
	if _, _, err := n[0].Propose(cmd(4)); !errors.Is(err, ErrNotPrimary) {
		t.Fatalf("superseded primary still serves: %v", err)
	}
	if _, ok := n[0].Append(2); ok {
		t.Fatal("superseded primary still replicates")
	}
}

func TestAlteredEntryRefused(t *testing.T) {
	_, n := group()
	n[0].Propose(cmd(5))
	n[0].Persist()
	req, _ := n[0].Append(1)
	req.Entries[0].Cmd.Value = "altered"
	if rep := n[1].HandleAppend(req); rep.OK {
		t.Fatal("replica accepted an entry whose digest does not match")
	}
	req, _ = n[0].Append(1)
	req.Entries[0].Index = 2
	if rep := n[1].HandleAppend(req); rep.OK {
		t.Fatal("replica accepted a gap")
	}
	req, _ = n[0].Append(1)
	req.Entries[0].Term = 2
	if rep := n[1].HandleAppend(req); rep.OK {
		t.Fatal("replica accepted an entry from a future term")
	}
	req, _ = n[0].Append(1)
	req.PrevIndex = 1
	if rep := n[1].HandleAppend(req); rep.OK {
		t.Fatal("replica accepted entries after a missing index")
	}
}

// An uncommitted suffix may be replaced; a committed index never (REP-2).
func TestCommittedPrefixNeverRewritten(t *testing.T) {
	d := &Disk{}
	r := Open(1, d)
	e := func(term, i uint64, c Command) Entry { return Entry{term, i, c.Digest(), c} }
	if !r.HandleAppend(AppendRequest{Term: 1, Entries: []Entry{e(1, 1, cmd(6)), e(1, 2, cmd(7))}, Commit: 1}).OK {
		t.Fatal("append refused")
	}
	if r.HandleAppend(AppendRequest{Term: 2, Entries: []Entry{e(2, 1, cmd(8))}}).OK || d.Log[0].Cmd != cmd(6) {
		t.Fatal("committed index rewritten")
	}
	if !r.HandleAppend(AppendRequest{Term: 2, PrevIndex: 1, PrevTerm: 1, Entries: []Entry{e(2, 2, cmd(9))}}).OK || len(d.Log) != 2 || d.Log[1].Cmd != cmd(9) {
		t.Fatal("uncommitted conflicting suffix not replaced")
	}
	if r.HandleAppend(AppendRequest{Term: 2, PrevIndex: 1, PrevTerm: 2, Entries: []Entry{e(2, 2, cmd(9))}}).OK {
		t.Fatal("accepted entries after a mismatching previous term")
	}
	// Commit covers only entries verified by this request.
	if !r.HandleAppend(AppendRequest{Term: 3, PrevIndex: 1, PrevTerm: 1, Commit: 2}).OK || d.Commit != 1 {
		t.Fatal("unverified entry marked committed")
	}
	// A delayed shorter copy of a matching prefix truncates nothing.
	if !r.HandleAppend(AppendRequest{Term: 3}).OK || len(d.Log) != 2 {
		t.Fatal("delayed append truncated the log")
	}
}

func TestApplyExactlyOnce(t *testing.T) {
	put, del := cmd(10), cmd(10)
	del.RequestID, del.Delete, del.Value = "d", true, ""
	log := []Entry{{1, 1, put.Digest(), put}, {1, 2, put.Digest(), put}, {1, 3, del.Digest(), del}}
	s := Replay(log)
	s.apply(log[1]) // already applied index
	k := Key{put.Zone, put.Key}
	if s.Applied != 3 || s.Seq[put.Zone] != 2 || s.Receipts[put.RequestID].Index != 1 {
		t.Fatalf("duplicate RequestID or index applied twice: %+v", s)
	}
	if _, ok := s.Records[k]; ok || s.Tombstones[k] != 2 || s.Receipts["d"].Seq != 2 {
		t.Fatalf("delete did not leave a tombstone: %+v", s)
	}
}

func TestRequestMismatch(t *testing.T) {
	_, n := group()
	c := cmd(11)
	other := c
	other.Value = "other"
	n[0].Propose(c)
	if _, _, err := n[0].Propose(other); !errors.Is(err, ErrRequestMismatch) {
		t.Fatalf("pending: %v", err)
	}
	n[0].Persist()
	roundTrip(t, n[0], n[1], 1)
	n[0].Apply()
	if _, _, err := n[0].Propose(other); !errors.Is(err, ErrRequestMismatch) {
		t.Fatalf("applied: %v", err)
	}
	if _, _, err := n[1].Propose(c); !errors.Is(err, ErrNotPrimary) {
		t.Fatalf("replica accepted a proposal: %v", err)
	}
}
