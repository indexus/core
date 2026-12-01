package provisioner

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/indexus/go-indexus-core/internal/autoscale"
)

// The callers retain their existing target reservations until their hook
// returns. Only placement decisions are batched. Copies and launches run
// independently, outside the dispatcher lock.
type placementQueue struct {
	mu       sync.Mutex
	running  bool
	requests []*placementCall
}

type placementCall struct {
	ctx               context.Context
	requester, target string
	rate              float64
	recheck           bool
	reply             chan placementAnswer
}

type placementAnswer struct {
	record placementRecord
	env    []string
}

func (s *Server) awaitPlacement(ctx context.Context, dir, requester, target string, rate float64, recheck bool) (placementAnswer, error) {
	q := &s.dispatch
	call := &placementCall{ctx, requester, target, rate, recheck, make(chan placementAnswer, 1)}
	q.mu.Lock()
	q.requests = append(q.requests, call)
	if !q.running {
		q.running = true
		go q.run(s, dir)
	}
	q.mu.Unlock()
	select {
	case a := <-call.reply:
		return a, nil
	case <-ctx.Done():
		return placementAnswer{}, ctx.Err()
	}
}

func (q *placementQueue) run(s *Server, dir string) {
	for {
		machines := s.machineFacts(dir)
		q.mu.Lock()
		calls := q.requests
		q.requests = nil
		q.mu.Unlock()
		waiting := s.placeCalls(machines, calls)
		q.mu.Lock()
		q.requests = append(waiting, q.requests...)
		q.running = len(q.requests) > 0
		active := q.running
		q.mu.Unlock()
		if !active {
			return
		}
		if len(waiting) > 0 {
			time.Sleep(time.Second)
		}
	}
}

// All contenders see the same survey. planPlacement reserves each concrete
// receiver before the next decision. A donor without an eligible destination
// cannot prevent a different donor from using its own eligible machine.
func (s *Server) placeCalls(machines []autoscale.MachineFacts, calls []*placementCall) (waiting []*placementCall) {
	// Give a continuously renewed, still requested prefix priority after
	// one renewal window. Fresh requests compete on their relief rate.
	now := time.Now()
	s.mu.Lock()
	mature := func(c *placementCall) time.Time {
		w, ok := s.waiting[c.requester]
		if ok && w.target == c.target && now.Sub(w.renewed) < waitingMemory && now.Sub(w.since) >= waitingMemory {
			return w.since
		}
		return time.Time{}
	}
	heat := s.heatOf(machines)
	sort.SliceStable(calls, func(i, j int) bool {
		if hi, hj := heat(calls[i].requester), heat(calls[j].requester); hi != hj {
			return hi > hj
		}
		a, b := mature(calls[i]), mature(calls[j])
		if !a.Equal(b) {
			return !a.IsZero() && (b.IsZero() || a.Before(b))
		}
		return calls[i].rate > calls[j].rate
	})
	s.mu.Unlock()
	offers := 0
	for _, m := range machines {
		if ready, _ := autoscale.ReceiverOffer(m); ready {
			offers++
		}
	}
	for _, c := range calls {
		if c.ctx.Err() != nil {
			continue
		}
		if c.recheck && offers <= 0 {
			waiting = append(waiting, c)
			continue
		}
		record, env := s.planPlacement(machines, c.requester, c.target, c.rate, c.recheck)
		if c.recheck && (record.Machine == "" || record.Kind == autoscale.PlaceSlots) {
			waiting = append(waiting, c)
			continue
		}
		if record.Machine != "" || record.capMachine != "" {
			offers--
		}
		c.reply <- placementAnswer{record, env}
	}
	return waiting
}

// heatOf ranks requesters by the CPU of their machine, in steps of 5 %, when
// HostReliefTarget is set (HOST-RELIEF-2): the hottest machine is placed
// first, since its copies are the ones that slow down as it heats. Without
// it, every requester ranks the same and the order is the previous one.
func (s *Server) heatOf(machines []autoscale.MachineFacts) func(string) int {
	if s.HostReliefTarget <= 0 {
		return func(string) int { return 0 }
	}
	byVNode := map[string]int{}
	for _, m := range machines {
		cpu, ok := m.HostCPUPct, m.HostCPUOK
		if !ok {
			cpu, ok = m.CPUPct, m.CPUOK
		}
		if !ok {
			continue
		}
		for _, v := range m.VNodes {
			byVNode[v] = int(cpu / 5)
		}
	}
	return func(requester string) int { return byVNode[requester] }
}
