package main

import (
	"testing"

	"github.com/indexus/go-indexus-core/indexus"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// A split's smaller cells replace the cell they come from, a fold's larger
// cell replaces the cells it covers, and an owner that did not answer is
// forgotten: a key always goes to the owner of the cell learned last.
func TestRoutesFollowSplitsAndFolds(t *testing.T) {
	cell := func(bits int, value byte) string {
		var r tree.Region
		for i := 0; i < bits; i++ {
			r.Mask[i/8] |= 128 >> (i % 8)
		}
		r.Value[0] = value & r.Mask[0]
		return indexus.EncodeCell(r)
	}
	id := func(first byte) tree.ID { return tree.ID{first, 1, 2} }
	var r routes
	if _, ok := r.owner(id(0x00)); ok {
		t.Fatal("a route before any was learned")
	}
	r.learn("http://a", cell(1, 0x00)) // a owns 0…
	r.learn("http://b", cell(1, 0x80)) // b owns 1…
	if o, _ := r.owner(id(0x40)); o != "http://a" {
		t.Fatalf("0100… goes to %q, want a", o)
	}
	r.learn("http://c", cell(2, 0x40)) // a split: c owns 01…
	if o, _ := r.owner(id(0x40)); o != "http://c" {
		t.Fatalf("after the split 0100… goes to %q, want c", o)
	}
	if o, ok := r.owner(id(0x00)); ok {
		t.Fatalf("00… still goes to %q: the split replaced a's cell, and a's half is not known yet", o)
	}
	r.learn("http://a", cell(2, 0x00))
	r.learn("http://d", cell(0, 0)) // a fold of everything into d
	if r.count() != 1 {
		t.Fatalf("%d routes after the fold, want 1", r.count())
	}
	if o, _ := r.owner(id(0xC0)); o != "http://d" {
		t.Fatalf("after the fold 11… goes to %q, want d", o)
	}
	r.learn("http://e", "not a cell")
	r.forget("http://d")
	if _, ok := r.owner(id(0xC0)); ok || r.count() != 0 {
		t.Fatal("a forgotten owner, or a malformed route, is still used")
	}
}
