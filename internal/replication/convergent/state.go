package convergent

import (
	"cmp"
	"maps"
	"slices"
)

// State is the durable state of one zone on one replica: the winning version
// of every ID, receipts, the version vector and aggregates kept by exact
// delta. For every dot the vector covers, Records holds that dot's version or
// one that wins over it.
type State struct {
	Records  map[string]Version
	Receipts map[string]Receipt
	Vector   Vector

	Live int64 // records not deleted
	Sum  int64 // sum of Value over live records

	Overwrites       uint64 // versions dropped against a concurrent version
	RequestConflicts uint64 // one request ID, two commands
}

func NewState() *State {
	return &State{Records: map[string]Version{}, Receipts: map[string]Receipt{}, Vector: NewVector()}
}

// Apply merges one version. It reports whether the visible record changed.
func (s *State) Apply(v Version) bool {
	if s.Vector.Covers(v.Dot) {
		return false
	}
	s.Vector.Add(v.Dot)
	cur, ok := s.Records[v.ID]
	if ok && !Wins(v, cur) {
		if cur.Ver >= v.Ver && cur != v {
			s.Overwrites++
		}
		return false
	}
	if ok {
		if cur.Ver >= v.Ver {
			s.Overwrites++
		}
		if !cur.Deleted {
			s.Live--
			s.Sum -= cur.Value
		}
	}
	if !v.Deleted {
		s.Live++
		s.Sum += v.Value
	}
	s.Records[v.ID] = v
	return true
}

// ApplyReceipt merges one receipt.
func (s *State) ApplyReceipt(r Receipt) {
	cur, ok := s.Receipts[r.RequestID]
	if ok && cur.Command != r.Command {
		s.RequestConflicts++
	}
	if !ok || receiptWins(r, cur) {
		s.Receipts[r.RequestID] = r
	}
}

// Delta is what a replica sends so that another, whose vector is known,
// receives every effect it misses.
type Delta struct {
	Versions []Version
	Receipts []Receipt
	Vector   Vector
}

// DeltaSince returns the versions and receipts whose dots known does not
// cover, in a deterministic order, with a copy of this replica's vector.
func (s *State) DeltaSince(known Vector) Delta {
	d := Delta{Vector: s.Vector.Clone()}
	for _, id := range slices.Sorted(maps.Keys(s.Records)) {
		if v := s.Records[id]; !known.Covers(v.Dot) {
			d.Versions = append(d.Versions, v)
		}
	}
	if injected != NoReceiptReplication {
		for _, rid := range slices.Sorted(maps.Keys(s.Receipts)) {
			if r := s.Receipts[rid]; !known.Covers(r.Result.Dot) {
				d.Receipts = append(d.Receipts, r)
			}
		}
	}
	return d
}

// Merge applies a delta, then extends the vector. The order matters: the
// vector may only cover what the state already holds.
func (s *State) Merge(d Delta) {
	for _, v := range d.Versions {
		s.Apply(v)
	}
	for _, r := range d.Receipts {
		s.ApplyReceipt(r)
	}
	s.Vector.Merge(d.Vector)
}

// Recount recomputes the aggregates from the records (audit, check A3).
func (s *State) Recount() (live, sum int64) {
	for _, v := range s.Records {
		if !v.Deleted {
			live++
			sum += v.Value
		}
	}
	return live, sum
}

// SameData reports whether two states hold the same records, receipts and
// vector (check A2). Counters are local and not compared.
func (s *State) SameData(o *State) bool {
	return maps.Equal(s.Records, o.Records) && maps.Equal(s.Receipts, o.Receipts) && s.Vector.Equal(o.Vector)
}

// Clone copies the durable state, for a crash that keeps the disk.
func (s *State) Clone() *State {
	c := *s
	c.Records = maps.Clone(s.Records)
	c.Receipts = maps.Clone(s.Receipts)
	c.Vector = s.Vector.Clone()
	return &c
}

// Has reports whether the state holds v or a version that wins over it.
func (s *State) Has(v Version) bool {
	cur, ok := s.Records[v.ID]
	return ok && (cur == v || Wins(cur, v))
}

func sortedMembers(m map[Member]*peer) []Member {
	return slices.SortedFunc(maps.Keys(m), func(a, b Member) int { return cmp.Compare(a, b) })
}
