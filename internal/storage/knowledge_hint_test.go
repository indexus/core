package storage

import (
	"testing"
	"time"
)

func TestCachedFactsDigestNeverRebuildsOnMiss(t *testing.T) {
	t.Parallel()
	s, _ := routingStore(t)
	r, err := s.CausalRouting()
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := s.CachedFactsDigest(); !ok || got != r.FactsDigest() {
		t.Fatal("cached hint differs from committed facts")
	}
	s.causalCache.Store(nil)
	s.causalPrevious.Store(nil)
	s.causalCacheMu.Lock()
	defer s.causalCacheMu.Unlock()
	done := make(chan bool, 1)
	go func() { _, ok := s.CachedFactsDigest(); done <- ok }()
	select {
	case ok := <-done:
		if ok {
			t.Fatal("missing snapshot returned as current")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Knowledge hint waited for control reconstruction")
	}
}
