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

// A control-call follower does not wait forever behind a slow carrier.
func TestKnowledgeCarrierWaitIsBounded(t *testing.T) {
	var w knowledgeWire
	version := [32]byte{1}
	done, full, skip := w.carryFull(context.Background(), "peer", version, false)
	if !full || skip {
		t.Fatal("first call must carry the bundle")
	}
	defer done()
	saved := knowledgeCarryWait
	knowledgeCarryWait = 20 * time.Millisecond
	defer func() { knowledgeCarryWait = saved }()
	started := time.Now()
	followerDone, followerFull, followerSkip := w.carryFull(context.Background(), "peer", version, false)
	followerDone()
	if !followerFull || followerSkip {
		t.Fatal("a control follower behind a slow carrier must send the bundle itself")
	}
	if waited := time.Since(started); waited > time.Second {
		t.Fatalf("follower waited %s", waited)
	}
}

// A write follower skips knowledge immediately while a carrier is already in
// flight instead of blocking 2 s and stampeding the receiver with full bundles.
func TestKnowledgeWriteFollowerSkipsInsteadOfStampeding(t *testing.T) {
	var w knowledgeWire
	version := [32]byte{2}
	done, full, skip := w.carryFull(context.Background(), "peer", version, true)
	if !full || skip {
		t.Fatal("first write must carry the bundle")
	}
	defer done()
	started := time.Now()
	fDone, fFull, fSkip := w.carryFull(context.Background(), "peer", version, true)
	fDone()
	if fFull || !fSkip {
		t.Fatalf("write follower got full=%v skip=%v, want false, true", fFull, fSkip)
	}
	if waited := time.Since(started); waited > 50*time.Millisecond {
		t.Fatalf("write follower blocked for %s", waited)
	}
}
