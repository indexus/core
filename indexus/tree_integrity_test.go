package indexus

import (
	"fmt"
	"testing"
	"time"
)

// Guarantee P3: no key aliases itself and no walk can loop. Shrink and Traverse
// are the two places a bad edge gets created or followed, so they are pinned
// together — a fix on one side that leaves the other open is not a fix.

func listKeys(s *Set) []string {
	out := make([]string, 0, len(s.List()))
	for k := range s.List() {
		out = append(out, k)
	}
	return out
}

// Root shrink used precision=0, so location "@" yielded child "@" — the set
// being shrunk. That recursed forever and/or installed a self-key aggregate.
func TestShrinkRootItemsDoNotSelfAlias(t *testing.T) {
	base := fakeBase{length: 2}
	root := NewSet()
	sets := map[string]*Set{"@": root}

	root.add("@:x", leaf(), 1)
	root.add("@:y", leaf(), 1)

	done := make(chan struct{})
	go func() {
		root.Shrink(base, sets, "@", 1, nil)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Shrink hung/stack-overflowed on @: leaves")
	}

	if _, ok := root.Get("@"); ok {
		t.Fatalf("self-key @ present after root shrink; keys=%v", listKeys(root))
	}
	for _, k := range []string{"@:x", "@:y"} {
		if _, ok := root.Get(k); !ok {
			t.Fatalf("leaf %q dropped; keys=%v", k, listKeys(root))
		}
	}
}

func TestShrinkDropsExistingSelfAggregate(t *testing.T) {
	base := fakeBase{length: 4}
	zone := NewSet()
	sets := map[string]*Set{"abcde": zone}
	zone.Put("abcde", NewAbelian(9, []float64{9}))
	zone.add("abcde:1", leaf(), 4)
	zone.Shrink(base, sets, "abcde", 4, nil)
	if _, ok := zone.Get("abcde"); ok {
		t.Fatalf("shrink should drop the self-aggregate; keys=%v", listKeys(zone))
	}
}

func TestAddRootItemsNoSelfKey(t *testing.T) {
	p := newReadProjection("@", fakeBase{length: 2})
	for i := 0; i < 20; i++ {
		p.add("@", fmt.Sprintf("id-%d", i), []float64{1})
	}
	root := p.result("@")
	if root.Count() != 20 {
		t.Fatalf("root count=%d want 20", root.Count())
	}
	if _, ok := root.Get("@"); ok {
		t.Fatalf("Add(@) created a self-key; keys=%v", listKeys(root))
	}
}
