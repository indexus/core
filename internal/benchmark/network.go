package benchmark

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/indexus/go-indexus-core/indexus"
	"github.com/indexus/go-indexus-core/internal/adapter/peer"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/cluster"
	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// network is the in-memory transport. In summaries mode every request reaches
// the full indexus.Node handler, so derived counters see the same traffic as
// production; otherwise it reaches the bare mesh.Service. Hosts can be added
// while the run is in flight (spawned vnodes).
type network struct {
	mu       sync.RWMutex
	nodes    map[string]*mesh.Service
	handlers map[string]func(context.Context, mesh.Request) (mesh.Response, error)
	machine  map[string]int
	latency  time.Duration
	slots    map[int]chan struct{}
	slotSize int
	service  time.Duration
	calls    atomic.Int64
	// Per-kind counters isolate the derived-summary protocol from data traffic.
	writes, inventory, contributes, gets, cross atomic.Int64
	// maxHops is the deepest forwarding chain seen on a write; bouncing between
	// holders shows up here long before it shows in call counts.
	maxHops atomic.Int64
}

const clientMachine = -1

// sourced is one caller's view of the network: a vnode on a machine, or an
// external client. Only cross-machine hops pay the configured latency.
type sourced struct {
	net     *network
	machine int
}

func (s sourced) Exchange(ctx context.Context, host string, req mesh.Request) (mesh.Response, error) {
	return s.net.exchange(ctx, s.machine, host, req)
}

func (n *network) exchange(ctx context.Context, from int, host string, req mesh.Request) (mesh.Response, error) {
	n.calls.Add(1)
	switch req.Kind {
	case "write":
		n.writes.Add(1)
		for {
			seen := n.maxHops.Load()
			if int64(req.Hops) <= seen || n.maxHops.CompareAndSwap(seen, int64(req.Hops)) {
				break
			}
		}
	case "inventory":
		n.inventory.Add(1)
	case mesh.KindSummaryContribute:
		n.contributes.Add(1)
	case mesh.KindSummaryGet:
		n.gets.Add(1)
	}
	if err := ctx.Err(); err != nil {
		return mesh.Response{}, err
	}
	n.mu.RLock()
	target, known := n.machine[host]
	handler := n.handlers[host]
	service := n.nodes[host]
	slot := n.slots[target]
	n.mu.RUnlock()
	if !known {
		return mesh.Response{}, fmt.Errorf("unknown benchmark host %s", host)
	}
	if target != from {
		n.cross.Add(1)
		if n.latency > 0 {
			select {
			case <-ctx.Done():
				return mesh.Response{}, ctx.Err()
			case <-time.After(n.latency):
			}
		}
	}
	// Slots only serialize the synthetic service sleep. Holding them across the
	// Bolt handler with the campaign's 2-slot budget would cap a machine at a
	// handful of writes/s and hide the real bottleneck (ApplyRecord latency
	// under fan-in). Nested same-machine calls therefore cannot deadlock on
	// slots either: the slot is released before Handle runs.
	if slot != nil {
		select {
		case <-ctx.Done():
			return mesh.Response{}, ctx.Err()
		case slot <- struct{}{}:
		}
	}
	if n.service > 0 {
		select {
		case <-ctx.Done():
			if slot != nil {
				<-slot
			}
			return mesh.Response{}, ctx.Err()
		case <-time.After(n.service):
		}
	}
	if slot != nil {
		<-slot
	}
	begin := time.Now()
	var response mesh.Response
	var err error
	if handler != nil {
		response, err = handler(ctx, req)
	} else {
		response, err = service.Handle(ctx, req)
	}
	elapsed := time.Since(begin)
	if slowCallTrace && elapsed > 3*time.Second {
		fmt.Fprintf(os.Stderr, "slowcall %s to=%s from=%d took=%dms err=%v hops=%d\n", req.Kind, host, from, elapsed.Milliseconds(), err, req.Hops)
	}
	return response, err
}

var slowCallTrace = os.Getenv("INDEXUS_SLOWCALL_TRACE") != ""

func (n *network) register(host string, machine int, s *mesh.Service, handler func(context.Context, mesh.Request) (mesh.Response, error)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.nodes[host] = s
	n.machine[host] = machine
	if n.slots != nil && n.slots[machine] == nil {
		n.slots[machine] = make(chan struct{}, n.slotSize)
	}
	if handler != nil {
		n.handlers[host] = handler
	}
}

// vnode is one running member: its service, its indexus node in summaries
// mode, and the simulated machine hosting it.
type vnode struct {
	service *mesh.Service
	node    *indexus.Node
	machine int
	index   int
	spawned bool
	// acquired is closed when the background acquisition of this joiner's
	// cell ends; acquireErr is its terminal error, nil once the cell is held.
	acquired   chan struct{}
	acquireErr error
}

// meshNodes is the opened fixture. Members can be appended by the scaling
// policy while writers, observers and the update ticker read snapshots.
type meshNodes struct {
	mu      sync.RWMutex
	members []*vnode
	// acquiring counts background cell acquisitions; closeMesh waits for it.
	acquiring sync.WaitGroup
	config    Config
	dir       string
	net       *network
	root      protocol.VNodeDescriptor
	genesis   causal.Genesis
}

func (m *meshNodes) snapshot() []*vnode {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]*vnode(nil), m.members...)
}

func (m *meshNodes) services() []*mesh.Service {
	members := m.snapshot()
	out := make([]*mesh.Service, len(members))
	for i, v := range members {
		out[i] = v.service
	}
	return out
}

func (m *meshNodes) nodes() []*indexus.Node {
	var out []*indexus.Node
	for _, v := range m.snapshot() {
		if v.node != nil {
			out = append(out, v.node)
		}
	}
	return out
}

func (m *meshNodes) len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.members)
}

func (m *meshNodes) at(i int) *vnode {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.members[i]
}

func (m *meshNodes) join(ctx context.Context, i int) error {
	v := m.at(i)
	if v.node != nil {
		return v.node.JoinCausalCluster(ctx)
	}
	return v.service.Join(ctx)
}

// refreshViews makes every node re-read its certified topology. Production
// does this on each received request and in the Refresh job.
func (m *meshNodes) refreshViews(ctx context.Context) {
	for _, node := range m.nodes() {
		_, _ = node.MeshData(ctx, mesh.Request{Kind: "exchange"})
	}
}

func storeOptions(c Config) cluster.DataOptions {
	logical := c.StorageMode == "logical" || c.StorageMode == "logical-batch"
	batch := c.StorageMode == "durable-batch" || c.StorageMode == "logical-batch"
	return cluster.DataOptions{NoSync: logical, BatchWrites: batch, BatchSize: 256, BatchDelay: time.Duration(c.BatchMS * float64(time.Millisecond))}
}

// openMember opens one vnode's store and service, and its indexus node in
// summaries mode. The caller initialises causal state and registers it.
func (m *meshNodes) openMember(index, machine int, id protocol.ID) (*vnode, error) {
	c := m.config
	name := fmt.Sprintf("node-%02d", index)
	if c.Summaries {
		name = protocol.EncodeName(id)
	}
	host := fmt.Sprintf("http://m%d-v%d:1", machine, index)
	store, err := cluster.OpenDataWithOptions(filepath.Join(m.dir, fmt.Sprintf("node-%02d.db", index)), name, "benchmark", c.Capacity, storeOptions(c))
	if err != nil {
		return nil, err
	}
	holder, err := store.CausalHolder(host)
	if err != nil {
		store.Close()
		return nil, err
	}
	v := &vnode{machine: machine, index: index}
	v.service = &mesh.Service{Store: store, Self: holder, VNode: protocol.VNodeDescriptor{Name: name, ID: id}, Peers: sourced{m.net, machine}}
	return v, nil
}

// enable builds the indexus node over an initialised store and registers the
// member on the network.
func (m *meshNodes) enable(v *vnode) error {
	var handler func(context.Context, mesh.Request) (mesh.Response, error)
	if m.config.Summaries {
		delegation := m.config.Delegation
		if delegation <= 0 {
			delegation = 64
		}
		settings, err := indexus.NewSettings(v.service.VNode.Name, 1, time.Second, delegation)
		if err != nil {
			return err
		}
		node, err := indexus.NewNode(settings, peer.NewContact, nil)
		if err != nil {
			return err
		}
		if err := node.EnableCausalCluster(v.service); err != nil {
			return err
		}
		v.node = node
		handler = node.MeshData
	}
	m.net.register(v.service.Self.Host, v.machine, v.service, handler)
	m.mu.Lock()
	m.members = append(m.members, v)
	m.mu.Unlock()
	return nil
}

// memberByName returns the open member with this causal name, or nil. The
// scaler uses it to resume an orphaned joiner instead of opening a second
// member for the same fork.
func (m *meshNodes) memberByName(name string) *vnode {
	if m == nil || name == "" {
		return nil
	}
	for _, v := range m.snapshot() {
		if v.service != nil && v.service.VNode.Name == name {
			return v
		}
	}
	return nil
}

func openMesh(c Config, dir string) (*network, *meshNodes, error) {
	n := &network{
		nodes:    map[string]*mesh.Service{},
		handlers: map[string]func(context.Context, mesh.Request) (mesh.Response, error){},
		machine:  map[string]int{},
		latency:  time.Duration(c.LatencyMS * float64(time.Millisecond)),
		service:  time.Duration(c.MachineServiceMS * float64(time.Millisecond)),
	}
	if c.MachineSlots > 0 {
		n.slots = map[int]chan struct{}{}
		n.slotSize = c.MachineSlots
		for machine := 0; machine < max(c.Machines, 1); machine++ {
			n.slots[machine] = make(chan struct{}, c.MachineSlots)
		}
	}
	fixture := &meshNodes{config: c, dir: dir, net: n}
	count := c.Nodes
	if c.JoinAt > 0 {
		count++
	}
	machines := max(c.Machines, 1)
	var opened []*vnode
	fail := func(err error) (*network, *meshNodes, error) {
		for _, v := range opened {
			_ = v.service.Store.Close()
		}
		return nil, fixture, err
	}
	for i := 0; i < count; i++ {
		// Evenly spaced routing IDs isolate distribution skew from random node skew.
		v, err := fixture.openMember(i, i%machines, protocol.ID{byte(i * 256 / count), 1})
		if err != nil {
			return fail(err)
		}
		opened = append(opened, v)
	}
	fixture.root = opened[0].service.VNode
	fixture.genesis = causal.Genesis{Cluster: "benchmark", Holder: opened[0].service.Self}
	for _, v := range opened {
		if err := v.service.Store.InitCausal(fixture.root, fixture.genesis); err != nil {
			return fail(err)
		}
	}
	for _, v := range opened {
		if err := fixture.enable(v); err != nil {
			return fail(err)
		}
	}
	return n, fixture, nil
}

// Acquisition retries JoinCausalCluster with exponential backoff between
// these bounds: a diverging warm mirror (ErrRhoDiverged) under sustained load
// must not re-scan the donor's region every few milliseconds.
const (
	acquireMinBackoff = 20 * time.Millisecond
	acquireMaxBackoff = 5 * time.Second
	activationPoll    = 20 * time.Millisecond
)

// spawn adds a vnode on machine with the given ID, initialises it from the
// genesis and starts its join. It returns once the joiner is active — ACT-1:
// its first region is installed and writers route to it — or fails. The rest
// of the cell is acquired in the background (acquire), as a production node
// does through Join and the maintenance Rebalance; callers that need the
// cell fully held wait on v.acquired. It is the benchmark's stand-in for the
// issuer that starts a new process.
func (m *meshNodes) spawn(ctx context.Context, machine int, id protocol.ID) (*vnode, error) {
	v, err := m.openMember(m.len(), machine, id)
	if err != nil {
		return nil, err
	}
	if err := v.service.Store.InitCausal(m.root, m.genesis); err != nil {
		_ = v.service.Store.Close()
		return nil, err
	}
	v.spawned = true
	if err := m.enable(v); err != nil {
		_ = v.service.Store.Close()
		return nil, err
	}
	m.reacquire(ctx, v)
	ticker := time.NewTicker(activationPoll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return v, ctx.Err()
		case <-v.acquired:
			// Covered implies active; otherwise the join ended in error.
			return v, v.acquireErr
		case <-ticker.C:
		}
		active, err := m.activated(v)
		if err != nil {
			return v, err
		}
		if active {
			return v, nil
		}
	}
}

// activated reports whether v is in its own certified view.
func (m *meshNodes) activated(v *vnode) (bool, error) {
	replica, err := v.service.Store.CausalRouting()
	if err != nil {
		return false, err
	}
	return replica.Current().HasName(v.service.VNode.Name), nil
}

// reacquire starts (or restarts, for an orphaned joiner) the background
// acquisition of v's cell. It is idempotent while one is running.
func (m *meshNodes) reacquire(ctx context.Context, v *vnode) {
	m.mu.Lock()
	if v.acquired != nil {
		select {
		case <-v.acquired:
			// The previous acquisition ended: start a fresh one.
		default:
			m.mu.Unlock()
			return
		}
	}
	done := make(chan struct{})
	v.acquired = done
	v.acquireErr = nil
	m.mu.Unlock()
	m.acquiring.Add(1)
	go func() {
		defer m.acquiring.Done()
		defer close(done)
		wait := acquireMinBackoff
		for {
			err := m.join(ctx, v.index)
			if err == nil || !knownTransient(err) || ctx.Err() != nil {
				v.acquireErr = err
				return
			}
			select {
			case <-ctx.Done():
				v.acquireErr = ctx.Err()
				return
			case <-time.After(wait):
			}
			wait = min(wait*2, acquireMaxBackoff)
		}
	}()
}

func closeMesh(m *meshNodes) {
	if m == nil {
		return
	}
	// Acquisitions are bounded by their context, which the caller cancels
	// before closing; wait so no join runs against a closed store.
	m.acquiring.Wait()
	for _, v := range m.snapshot() {
		_ = v.service.Store.Close()
	}
}

func settle(ctx context.Context, m *meshNodes, active int) error {
	members := m.snapshot()
	if active > len(members) {
		active = len(members)
	}
	services := members[:active]
	hosts := make([]string, len(services))
	for i, v := range services {
		hosts[i] = v.service.Self.Host
	}
	for round := 0; round < 3; round++ {
		for _, v := range services {
			if err := v.service.Sync(ctx, hosts); err != nil {
				return err
			}
			if err := v.service.Resume(ctx); err != nil {
				return err
			}
			if err := v.service.Rebalance(ctx); err != nil {
				return err
			}
		}
	}
	m.refreshViews(ctx)
	return nil
}
