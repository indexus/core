package storage

import (
	"testing"
	"time"
)

func TestCommittedCausalNeverRebuildsOnMiss(t *testing.T) {
	t.Parallel()
	s, _ := routingStore(t)
	r, err := s.CausalRouting()
	if err != nil {
		t.Fatal(err)
	}
	if got := s.committedCausal(); got == nil || got.state.MembershipDigest != r.snapshot.state.MembershipDigest {
		t.Fatal("cached hint differs from committed facts")
	}
	s.causalCache.Store(nil)
	s.causalPrevious.Store(nil)
	s.causalCacheMu.Lock()
	defer s.causalCacheMu.Unlock()
	done := make(chan bool, 1)
	go func() { done <- s.committedCausal() != nil }()
	select {
	case ok := <-done:
		if ok {
			t.Fatal("missing snapshot returned as current")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("MembershipDigest hint waited for control reconstruction")
	}
}

// Routing resolves a holder per zone: while nothing was committed, asking
// for the committed snapshot again reads nothing and allocates nothing, and
// the first commit that changes the control state is seen at once.
func TestCommittedCausalIsFreeBetweenCommits(t *testing.T) {
	s, _ := routingStore(t)
	if _, err := s.CausalRouting(); err != nil {
		t.Fatal(err)
	}
	before := s.committedCausal()
	if before == nil {
		t.Fatal("no committed snapshot after a routing read")
	}
	if n := testing.AllocsPerRun(100, func() {
		if s.committedCausal() != before {
			t.Fatal("snapshot changed without a commit")
		}
	}); n != 0 {
		t.Fatalf("committedCausal allocates %v objects between commits", n)
	}
	if err := s.update(func(tx *Tx) error { return tx.put(meta(controlVersionKey), []byte("another-version")) }); err != nil {
		t.Fatal(err)
	}
	if got := s.committedCausal(); got == before {
		t.Fatal("stale snapshot served after the control version changed")
	}
}
