package mesh

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// slowFullTransport counts calls that carry the full bundle and makes them
// slow, as a large bundle is on a real link.
type slowFullTransport struct {
	net  *network
	full atomic.Int64
}

func (t *slowFullTransport) Exchange(ctx context.Context, host string, in Request) (Response, error) {
	if in.Knowledge != nil {
		t.full.Add(1)
		time.Sleep(50 * time.Millisecond)
	}
	return t.net.Exchange(ctx, host, in)
}

// REM-121: after a topology change, concurrent calls to one peer must not
// each carry the whole bundle. One carries it, the others send a reference.
func TestKnowledgeCarriedOncePerPeerUnderConcurrentCalls(t *testing.T) {
	t.Parallel()
	net, nodes := meshFixture(t, 2)
	sender, receiver := nodes[1], nodes[0]
	wire := &slowFullTransport{net: net}
	sender.Peers = wire
	const writers = 32
	start := make(chan struct{})
	failures := make(chan error, writers)
	var wait sync.WaitGroup
	for i := range writers {
		wait.Add(1)
		go func(i int) {
			defer wait.Done()
			<-start
			out, err := sender.call(context.Background(), receiver.Self.Host, knowledgeWrite(fmt.Sprint(i)))
			if err == nil && !out.Applied {
				err = fmt.Errorf("writer %d not applied", i)
			}
			if err != nil {
				failures <- err
			}
		}(i)
	}
	close(start)
	wait.Wait()
	close(failures)
	for err := range failures {
		t.Error(err)
	}
	knowledgeAssertRows(t, receiver, writers)
	if n := wire.full.Load(); n != 1 {
		t.Fatalf("%d concurrent calls carried the full bundle, want 1", n)
	}
}

// A follower does not wait forever behind a slow carrier.
func TestKnowledgeCarrierWaitIsBounded(t *testing.T) {
	var w knowledgeWire
	version := [32]byte{1}
	done, full := w.carryFull(context.Background(), "peer", version)
	if !full {
		t.Fatal("first call must carry the bundle")
	}
	defer done()
	saved := knowledgeCarryWait
	knowledgeCarryWait = 20 * time.Millisecond
	defer func() { knowledgeCarryWait = saved }()
	started := time.Now()
	followerDone, followerFull := w.carryFull(context.Background(), "peer", version)
	followerDone()
	if !followerFull {
		t.Fatal("a follower behind a slow carrier must send the bundle itself")
	}
	if waited := time.Since(started); waited > time.Second {
		t.Fatalf("follower waited %s", waited)
	}
}
