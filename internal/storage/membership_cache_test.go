package storage

import (
	"testing"
	"time"
)

func TestCachedMembershipDigestNeverRebuildsOnMiss(t *testing.T) {
	t.Parallel()
	s, _ := routingStore(t)
	r, err := s.CausalRouting()
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := s.CachedMembershipDigest(); !ok || got != r.snapshot.state.MembershipDigest {
		t.Fatal("cached hint differs from committed facts")
	}
	s.causalCache.Store(nil)
	s.causalPrevious.Store(nil)
	s.causalCacheMu.Lock()
	defer s.causalCacheMu.Unlock()
	done := make(chan bool, 1)
	go func() { _, ok := s.CachedMembershipDigest(); done <- ok }()
	select {
	case ok := <-done:
		if ok {
			t.Fatal("missing snapshot returned as current")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("MembershipDigest hint waited for control reconstruction")
	}
}
