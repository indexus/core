package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"github.com/indexus/go-indexus-core/internal/protocol"
)

type testAuthority struct {
	mu    sync.Mutex
	state State
}

func (a *testAuthority) Read(context.Context) (*State, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	raw, _ := json.Marshal(a.state)
	var out State
	err := json.Unmarshal(raw, &out)
	return &out, err
}
func (a *testAuthority) Execute(ctx context.Context, c Command) (*State, error) {
	a.mu.Lock()
	err := a.state.apply(c)
	a.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return a.Read(ctx)
}

type testDataRPC struct {
	services        map[string]*DataService
	loseCertificate bool
}

func (r *testDataRPC) Call(ctx context.Context, endpoint string, req DataRequest) (DataResponse, error) {
	out, err := r.services[endpoint].Handle(ctx, req)
	if err == nil && req.Operation == "certify-batch" && r.loseCertificate {
		r.loseCertificate = false
		return DataResponse{}, errors.New("lost certificate response")
	}
	return out, err
}
func TestCoordinatorResumesAfterLostDurableCertificate(t *testing.T) {
	initial, begin, _ := proposal(t)
	authority := &testAuthority{state: initial}
	source := openTestData(t, filepath.Join(t.TempDir(), "source.db"), "donor")
	defer source.Close()
	target := openTestData(t, filepath.Join(t.TempDir(), "target.db"), "target")
	defer target.Close()
	if err := source.Reconcile(&initial); err != nil {
		t.Fatal(err)
	}
	record := Record{Collection: "demo", Location: "aa", ID: "acked", Metrics: []float64{3}}
	if _, err := source.Write(1, "client-1", record); err != nil {
		t.Fatal(err)
	}
	rpc := &testDataRPC{services: map[string]*DataService{"http://donor": {Store: source, Authority: authority}, "http://target": {Store: target, Authority: authority}}, loseCertificate: true}
	coordinator := &Coordinator{Authority: authority, Peers: rpc}
	ctx := context.Background()
	if _, err := coordinator.Change(ctx, begin); err == nil {
		t.Fatal("lost response did not interrupt coordinator")
	}
	state, err := authority.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if state.Topology.Generation != 1 {
		t.Fatal("published before certificate acknowledgement")
	}
	if id, err := source.Frozen(); err != nil || id != begin.ID {
		t.Fatal("source unilaterally thawed")
	}
	if _, err := coordinator.Change(ctx, begin); err != nil {
		t.Fatal(err)
	}
	z, _ := recordZone(record)
	snap, err := target.Snapshot(z)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Records) != 1 || snap.Records[0].ID != "acked" {
		t.Fatal("accepted write lost")
	}
	if _, err := source.Write(1, "stale-write", record); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("old owner accepted: %v", err)
	}
}

type beforeFreezeRPC struct {
	*testDataRPC
	source *DataStore
	record Record
	once   sync.Once
}

func (r *beforeFreezeRPC) Call(ctx context.Context, endpoint string, req DataRequest) (DataResponse, error) {
	var injected error
	if req.Operation == "freeze" {
		r.once.Do(func() { _, injected = r.source.Write(1, "created-during-copy", r.record) })
	}
	if injected != nil {
		return DataResponse{}, injected
	}
	return r.testDataRPC.Call(ctx, endpoint, req)
}
func TestFreezeInventoryIncludesZoneCreatedDuringCopy(t *testing.T) {
	state, begin, _ := proposal(t)
	authority := &testAuthority{state: state}
	source := openTestData(t, filepath.Join(t.TempDir(), "source.db"), "donor")
	defer source.Close()
	target := openTestData(t, filepath.Join(t.TempDir(), "target.db"), "target")
	defer target.Close()
	if err := source.Reconcile(&state); err != nil {
		t.Fatal(err)
	}
	if err := target.Reconcile(&state); err != nil {
		t.Fatal(err)
	}
	first := Record{Collection: "demo", Location: "aa", ID: "initial"}
	if _, err := source.Write(1, "initial-put", first); err != nil {
		t.Fatal(err)
	}
	added := Record{Collection: "demo", Location: "ab", ID: "new-zone"}
	z, _ := recordZone(added)
	view, _ := state.Topology.View()
	next, err := protocol.Apply(view, begin.Plan.Delta())
	if err != nil {
		t.Fatal(err)
	}
	if next.NameOf(next.Owner(z.ID)) != "target" {
		t.Fatal("fixture does not move new zone")
	}
	rpc := &beforeFreezeRPC{testDataRPC: &testDataRPC{services: map[string]*DataService{"http://donor": {Store: source, Authority: authority}, "http://target": {Store: target, Authority: authority}}}, source: source, record: added}
	coordinator := &Coordinator{Authority: authority, Peers: rpc}
	if _, err := coordinator.Change(context.Background(), begin); err != nil {
		t.Fatal(err)
	}
	snap, err := target.Snapshot(z)
	if err != nil || len(snap.Records) != 1 || snap.Records[0].ID != added.ID {
		t.Fatalf("new zone escaped activation: %+v %v", snap, err)
	}
}

func TestAbortedChangeDoesNotReportSuccess(t *testing.T) {
	state, begin, _ := proposal(t)
	authority := &testAuthority{state: state}
	if _, err := authority.Execute(context.Background(), begin); err != nil {
		t.Fatal(err)
	}
	if _, err := authority.Execute(context.Background(), Command{Cluster: "test", Kind: "abort", ID: begin.ID}); err != nil {
		t.Fatal(err)
	}
	c := &Coordinator{Authority: authority, Peers: &testDataRPC{services: map[string]*DataService{}}}
	// Resume includes best-effort reconcile; use a transport that returns errors
	// for unavailable endpoints and assert the decision cannot be mistaken for ACK.
	c.Peers = unavailableRPC{}
	if _, err := c.Change(context.Background(), begin); !errors.Is(err, ErrAborted) {
		t.Fatalf("aborted proposal result: %v", err)
	}
}

type unavailableRPC struct{}

func (unavailableRPC) Call(context.Context, string, DataRequest) (DataResponse, error) {
	return DataResponse{}, errors.New("offline")
}
