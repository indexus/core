// Package journal is the proposal log of one placement group, delivery 2 of
// docs/design/replication.md: a fixed primary (member 0) and two replicas, an
// append log acknowledged by a majority and kept apart from the visible state,
// and an atomic, idempotent application of committed commands.
//
// The topology and the term are fixed: there is no election and no automatic
// failover (delivery 3). Durable state lives in an in-memory Disk; a crash
// drops the Node and Open rebuilds it from the same Disk.
package journal

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"slices"
)

// Members is the size of the fixed voting configuration; 2 of 3 is a majority.
const Members = 3

var (
	ErrNotPrimary      = errors.New("journal: not the serving primary")
	ErrRequestMismatch = errors.New("journal: request ID reused for another command")
)

type Zone struct{ Collection, Path string }

// Command is a client mutation of one record, identified by its RequestID.
type Command struct {
	RequestID string
	Zone      Zone
	Key       string
	Delete    bool
	Value     string
}

// Digest is the command's fingerprint, checked on retry and on replication.
func (c Command) Digest() [32]byte {
	h := sha256.New()
	for _, s := range []string{c.RequestID, c.Zone.Collection, c.Zone.Path, c.Key, c.Value} {
		h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(s))))
		h.Write([]byte(s))
	}
	if c.Delete {
		h.Write([]byte{1})
	}
	return [32]byte(h.Sum(nil))
}

// Entry is a persisted proposal. Index is its 1-based position in the log.
type Entry struct {
	Term, Index uint64
	Digest      [32]byte
	Cmd         Command
}

type Key struct {
	Zone Zone
	Key  string
}

// Receipt is the outcome of an applied command; it is the client ACK.
type Receipt struct {
	Index, Seq uint64 // log index that applied it, zone sequence after it
	Digest     [32]byte
}

// State is the visible state. Records, tombstones, receipts, zone sequences
// and Applied change together, one committed entry at a time (REP-4).
type State struct {
	Applied    uint64
	Records    map[Key]string
	Tombstones map[Key]uint64 // zone sequence of the delete
	Receipts   map[string]Receipt
	Seq        map[Zone]uint64
}

func newState() State {
	return State{Records: map[Key]string{}, Tombstones: map[Key]uint64{}, Receipts: map[string]Receipt{}, Seq: map[Zone]uint64{}}
}

// apply installs the entry following Applied. An already applied index, or a
// RequestID that already has a receipt, advances nothing but Applied.
func (s *State) apply(e Entry) {
	if e.Index != s.Applied+1 {
		return
	}
	c := e.Cmd
	if _, done := s.Receipts[c.RequestID]; !done {
		s.Seq[c.Zone]++
		k := Key{c.Zone, c.Key}
		if c.Delete {
			delete(s.Records, k)
			s.Tombstones[k] = s.Seq[c.Zone]
		} else {
			s.Records[k] = c.Value
			delete(s.Tombstones, k)
		}
		s.Receipts[c.RequestID] = Receipt{e.Index, s.Seq[c.Zone], e.Digest}
	}
	s.Applied = e.Index
}

// Replay folds a log prefix from the empty state: the exact-replay reference.
func Replay(log []Entry) State {
	s := newState()
	for _, e := range log {
		s.apply(e)
	}
	return s
}

// Disk is what survives a process crash. Commit is the highest index known
// to be durable on a majority; only persisted entries are ever replicated.
type Disk struct {
	Term   uint64
	Log    []Entry
	Commit uint64
	State  State
}

type Node struct {
	id      int
	disk    *Disk
	pending []Entry         // proposed, not yet persisted: lost on crash
	match   [Members]uint64 // primary only: index durable on each member
	stale   bool            // a higher term exists: stop committing (REP-3)
}

// Open starts member id on disk, recovering committed but unapplied entries.
// Member 0 is the primary and bootstraps term 1.
func Open(id int, disk *Disk) *Node {
	if disk.State.Records == nil {
		disk.State = newState()
	}
	if id == 0 && disk.Term == 0 {
		disk.Term = 1
	}
	n := &Node{id: id, disk: disk}
	n.match[id] = uint64(len(disk.Log))
	n.Apply()
	return n
}

func (n *Node) serving() bool { return n.id == 0 && !n.stale }

// Propose submits c, or retries it. It returns the receipt once the command
// is committed and applied locally; until then done is false and the caller
// retries with the same command. A command is in the log at most once.
func (n *Node) Propose(c Command) (r Receipt, done bool, err error) {
	if !n.serving() {
		return r, false, ErrNotPrimary
	}
	d := c.Digest()
	if r, ok := n.disk.State.Receipts[c.RequestID]; ok {
		if r.Digest != d {
			return Receipt{}, false, ErrRequestMismatch
		}
		return r, true, nil
	}
	for _, e := range slices.Concat(n.disk.Log[n.disk.State.Applied:], n.pending) {
		if e.Cmd.RequestID == c.RequestID {
			if e.Digest != d {
				return r, false, ErrRequestMismatch
			}
			return r, false, nil
		}
	}
	n.pending = append(n.pending, Entry{Digest: d, Cmd: c})
	return r, false, nil
}

// Persist makes pending proposals durable locally, as one group commit.
func (n *Node) Persist() {
	for _, e := range n.pending {
		e.Term, e.Index = n.disk.Term, uint64(len(n.disk.Log))+1
		n.disk.Log = append(n.disk.Log, e)
	}
	n.pending = nil
	n.match[n.id] = uint64(len(n.disk.Log))
}

type AppendRequest struct {
	Term, PrevIndex, PrevTerm, Commit uint64
	Entries                           []Entry
}

type AppendReply struct {
	From        int
	Term, Match uint64 // Match: last index durable on From, if OK
	OK          bool
}

// Append builds the request carrying to's missing persisted entries.
func (n *Node) Append(to int) (AppendRequest, bool) {
	if !n.serving() || to <= 0 || to >= Members {
		return AppendRequest{}, false
	}
	prev := n.match[to]
	req := AppendRequest{Term: n.disk.Term, PrevIndex: prev, Commit: n.disk.Commit, Entries: slices.Clone(n.disk.Log[prev:])}
	if prev > 0 {
		req.PrevTerm = n.disk.Log[prev-1].Term
	}
	return req, true
}

// HandleAppend persists a replica's copy before replying. It refuses older
// terms, gaps, altered entries and any rewrite of its committed prefix.
func (n *Node) HandleAppend(req AppendRequest) AppendReply {
	d := n.disk
	if req.Term < d.Term {
		return AppendReply{From: n.id, Term: d.Term}
	}
	d.Term = req.Term
	rep := AppendReply{From: n.id, Term: d.Term}
	if req.PrevIndex > uint64(len(d.Log)) || req.PrevIndex > 0 && d.Log[req.PrevIndex-1].Term != req.PrevTerm {
		return rep
	}
	for i, e := range req.Entries {
		if e.Index != req.PrevIndex+uint64(i)+1 || e.Term > req.Term || e.Digest != e.Cmd.Digest() {
			return rep
		}
	}
	log := d.Log
	for _, e := range req.Entries {
		if e.Index <= uint64(len(log)) {
			if log[e.Index-1] == e {
				continue
			}
			if e.Index <= d.Commit {
				return rep
			}
			log = log[:e.Index-1]
		}
		log = append(log, e)
	}
	d.Log = log
	last := req.PrevIndex + uint64(len(req.Entries))
	if c := min(req.Commit, last); c > d.Commit {
		d.Commit = c
	}
	return AppendReply{From: n.id, Term: d.Term, Match: last, OK: true}
}

// HandleReply records what a replica holds durably and advances Commit to
// the highest index persisted by a majority (REP-1). A reply from a newer
// term retires the primary (REP-3). With a single fixed term, the Raft rule
// "commit only current-term entries" is left to delivery 3.
func (n *Node) HandleReply(rep AppendReply) {
	if n.id != 0 || rep.From <= 0 || rep.From >= Members {
		return
	}
	if rep.Term > n.disk.Term {
		n.stale = true
	}
	if n.stale || !rep.OK || rep.Match <= n.match[rep.From] {
		return
	}
	n.match[rep.From] = rep.Match
	sorted := n.match
	slices.Sort(sorted[:])
	if c := sorted[(Members-1)/2]; c > n.disk.Commit {
		n.disk.Commit = c
	}
}

// Apply installs every committed entry present locally.
func (n *Node) Apply() {
	s := &n.disk.State
	for s.Applied < n.disk.Commit && s.Applied < uint64(len(n.disk.Log)) {
		s.apply(n.disk.Log[s.Applied])
	}
}

// Get reads the applied state only: an uncommitted proposal is never visible.
func (n *Node) Get(z Zone, key string) (string, bool) {
	v, ok := n.disk.State.Records[Key{z, key}]
	return v, ok
}
