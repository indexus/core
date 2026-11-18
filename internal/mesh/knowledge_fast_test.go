package mesh

import (
	"testing"
	"time"
)

// KNOW-FAST: asking for the current knowledge frame never waits behind a
// rebuild. Under saturation every client write and every mesh reply asks for
// it; a shared lock there queued all of a node's requests behind one another.
func TestKnowledgeVersionDoesNotWaitForARebuild(t *testing.T) {
	t.Parallel()
	_, nodes := meshFixture(t, 1)
	s := nodes[0]
	want, err := s.KnowledgeVersion() // builds and caches the frame
	if err != nil {
		t.Fatal(err)
	}
	s.knowledge.build.Lock() // a rebuild in progress elsewhere
	defer s.knowledge.build.Unlock()
	done := make(chan error, 1)
	go func() {
		got, err := s.KnowledgeVersion()
		if err == nil && got != want {
			t.Errorf("version changed without a fact: %x != %x", got, want)
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("KnowledgeVersion waited for the rebuild lock with nothing to rebuild")
	}
}
