package causal

import (
	"errors"
	"fmt"
	"math/rand"
	"testing"

	"github.com/indexus/go-indexus-core/internal/tree"
)

// Reference model for linear authority knowledge (docs/protocol/linear-knowledge.md).
//
// The certificate graph is a history; what routing and write permission read
// is only its frontier: for every address, the terminal grant of its chain.
// A chain has one successor per token (AUTH-2), so two replicas always hold
// prefixes of the same chain for an address, and the longer prefix wins.
// The frontier is therefore a state CRDT: a map address -> (height, grant),
// joined by greatest height. Its size is the number of leaves, not of
// certificates ever issued.
type mapLeaf struct {
	Region tree.Region
	Height int
	Token  Token
	Holder Holder
}
type authorityMap []mapLeaf

func frontierOf(a *Authority) authorityMap {
	var out authorityMap
	var visit func(Token, int)
	visit = func(token Token, height int) {
		if digest, ok := a.next[token]; ok {
			for i := range a.Certificates[digest].Outputs {
				visit(Token{digest, i}, height+1)
			}
			return
		}
		grant, _ := a.Grant(token)
		out = append(out, mapLeaf{grant.Region, height, token, grant.Holder})
	}
	visit(a.Genesis.Token(), 0)
	return out
}

// join keeps, for every address, the leaf of greatest height. Equal heights
// with different tokens are two successors of one token: a fork, refused.
func (m authorityMap) join(o authorityMap) (authorityMap, error) {
	var out authorityMap
	keep := func(mine, theirs authorityMap, ties bool) error {
		for _, leaf := range mine {
			rest := []tree.Region{leaf.Region}
			for _, other := range theirs {
				if _, meets := leaf.Region.Intersect(other.Region); !meets {
					continue
				}
				if other.Height == leaf.Height && other.Token != leaf.Token {
					return ErrConflict
				}
				if other.Height > leaf.Height || (other.Height == leaf.Height && !ties) {
					var next []tree.Region
					for _, piece := range rest {
						next = append(next, piece.Subtract(other.Region)...)
					}
					rest = next
				}
			}
			for _, piece := range rest {
				out = append(out, mapLeaf{piece, leaf.Height, leaf.Token, leaf.Holder})
			}
		}
		return nil
	}
	if err := keep(m, o, true); err != nil {
		return nil, err
	}
	return out, keep(o, m, false)
}

func (m authorityMap) at(id tree.ID) (mapLeaf, int) {
	var found mapLeaf
	count := 0
	for _, leaf := range m {
		if leaf.Region.Contains(id) {
			found, count = leaf, count+1
		}
	}
	return found, count
}

// same compares two maps on every address of the 8-bit test space.
func (m authorityMap) same(o authorityMap) error {
	for key := 0; key < 256; key++ {
		id := tree.ID{byte(key)}
		a, na := m.at(id)
		b, nb := o.at(id)
		if na != 1 || nb != 1 {
			return fmt.Errorf("key %d covered %d and %d times", key, na, nb)
		}
		if a.Height != b.Height || a.Token != b.Token || a.Holder != b.Holder {
			return fmt.Errorf("key %d: %v/%d vs %v/%d", key, a.Holder, a.Height, b.Holder, b.Height)
		}
	}
	return nil
}

// randomHistory issues splits, whole-grant moves and returns over an 8-bit
// space, always from the current holder of a terminal grant.
func randomHistory(rng *rand.Rand, n int) (Genesis, []Certificate) {
	genesis := Genesis{Cluster: "map", Holder: Holder{"v0", "h0", "d0"}}
	authority, _ := NewAuthority(genesis)
	var certs []Certificate
	for len(certs) < n {
		leaves, _ := authority.Leaves(tree.Region{})
		token := leaves[rng.Intn(len(leaves))]
		grant, _ := authority.Grant(token)
		part := grant.Region
		for bit := uint8(0); bit < 8; bit++ {
			if tree.Bit(part.Mask, bit) == 0 && rng.Intn(3) == 0 {
				part.Mask = tree.SetBit(part.Mask, bit, 1)
				part.Value = tree.SetBit(part.Value, bit, uint8(rng.Intn(2)))
			}
		}
		v := rng.Intn(6)
		to := Holder{fmt.Sprint("v", v), fmt.Sprint("h", v), fmt.Sprint("d", v)}
		if to == grant.Holder {
			continue
		}
		outputs := []Grant{{part, to}}
		for _, rest := range grant.Region.Subtract(part) {
			outputs = append(outputs, Grant{rest, grant.Holder})
		}
		c := Certificate{Cluster: genesis.Cluster, Operation: fmt.Sprint("op", len(certs)), Previous: token, From: grant.Holder, Outputs: outputs}
		if err := authority.Add(c); err != nil {
			panic(err)
		}
		certs = append(certs, c)
	}
	return genesis, certs
}

// knows builds a replica that learned an ancestor-closed random part of the history.
func knows(rng *rand.Rand, genesis Genesis, certs []Certificate) (*Authority, []Certificate) {
	authority, _ := NewAuthority(genesis)
	var kept []Certificate
	for _, c := range certs {
		if rng.Intn(3) != 0 && authority.Add(c) == nil {
			kept = append(kept, c)
		}
	}
	return authority, kept
}

// MAP-1: the frontier of a union of histories is the join of their frontiers,
// and the join is commutative, associative and idempotent.
func TestMAP1_FrontierJoinEqualsHistoryUnion(t *testing.T) {
	for seed := int64(0); seed < 300; seed++ {
		rng := rand.New(rand.NewSource(seed))
		genesis, certs := randomHistory(rng, 5+rng.Intn(40))
		a, ka := knows(rng, genesis, certs)
		b, kb := knows(rng, genesis, certs)
		c, kc := knows(rng, genesis, certs)
		fa, fb, fc := frontierOf(a), frontierOf(b), frontierOf(c)
		union := func(parts ...[]Certificate) authorityMap {
			all, _ := NewAuthority(genesis)
			for _, part := range parts {
				if err := all.Merge(part); err != nil {
					t.Fatalf("seed %d: %v", seed, err)
				}
			}
			return frontierOf(all)
		}
		ab, err := fa.join(fb)
		if err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		if err := ab.same(union(ka, kb)); err != nil {
			t.Fatalf("seed %d union: %v", seed, err)
		}
		ba, _ := fb.join(fa)
		if err := ab.same(ba); err != nil {
			t.Fatalf("seed %d commutative: %v", seed, err)
		}
		aa, _ := fa.join(fa)
		if err := aa.same(fa); err != nil {
			t.Fatalf("seed %d idempotent: %v", seed, err)
		}
		left, _ := ab.join(fc)
		bc, _ := fb.join(fc)
		right, _ := fa.join(bc)
		if err := left.same(right); err != nil {
			t.Fatalf("seed %d associative: %v", seed, err)
		}
		if err := left.same(union(ka, kb, kc)); err != nil {
			t.Fatalf("seed %d three-way union: %v", seed, err)
		}
	}
}

// MAP-2: two successors of one token meet at equal height and are refused,
// whichever replica joins first.
func TestMAP2_ForkIsRefusedByJoin(t *testing.T) {
	genesis := Genesis{Cluster: "map", Holder: Holder{"v0", "h0", "d0"}}
	fork := func(to string) authorityMap {
		authority, _ := NewAuthority(genesis)
		c := Certificate{Cluster: genesis.Cluster, Operation: "to-" + to, Previous: genesis.Token(), From: genesis.Holder, Outputs: []Grant{{tree.Region{}, Holder{to, to, to}}}}
		if err := authority.Add(c); err != nil {
			t.Fatal(err)
		}
		return frontierOf(authority)
	}
	x, y := fork("x"), fork("y")
	if _, err := x.join(y); !errors.Is(err, ErrConflict) {
		t.Fatalf("x join y: %v", err)
	}
	if _, err := y.join(x); !errors.Is(err, ErrConflict) {
		t.Fatalf("y join x: %v", err)
	}
}
