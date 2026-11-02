package clusterwire

import (
	"context"
	"errors"
	"github.com/indexus/go-indexus-core/internal/cluster"
	"github.com/indexus/go-indexus-core/internal/mesh"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestSharedHTTPPoolPreservesRefusalAndCancellation(t *testing.T) {
	first, second := NewClient(), NewClient()
	if first.HTTP != second.HTTP || first.HTTP != sharedHTTPClient {
		t.Fatal("default clients do not share a pool")
	}
	transport, ok := sharedHTTPClient.Transport.(*http.Transport)
	if !ok || transport.MaxIdleConns != 512 || transport.MaxIdleConnsPerHost != 128 || transport.MaxConnsPerHost != 128 || !transport.ForceAttemptHTTP2 {
		t.Fatal("missing explicit transport budgets")
	}
	var connections atomic.Int64
	server := httptest.NewUnstartedServer(&Handler{Mesh: func(context.Context, mesh.Request) (mesh.Response, error) {
		return mesh.Response{NeedKnowledge: true}, &cluster.WriteAdmissionError{Pending: 2, MaxPending: 2, Bytes: 100, MaxBytes: 100}
	}})
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	defer server.Close()
	// A zero-value Client uses the same shared pool as explicitly constructed clients.
	for _, client := range []*Client{first, second, {}} {
		response, err := client.Exchange(context.Background(), server.URL, mesh.Request{Kind: "write"})
		if !errors.Is(err, cluster.ErrWriteOverload) || !response.NeedKnowledge {
			t.Fatalf("lost typed refusal or envelope: %+v %v", response, err)
		}
	}
	if connections.Load() != 1 {
		t.Fatalf("pool opened %d connections for sequential calls", connections.Load())
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := first.Exchange(ctx, server.URL, mesh.Request{Kind: "exchange"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled RPC: %v", err)
	}
}

func TestSharedHTTPPoolKeepsRequestDeadline(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { close(started); <-release }))
	defer server.Close()
	defer close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := NewClient().Exchange(ctx, server.URL, mesh.Request{Kind: "exchange"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline replaced by transport timeout: %v", err)
	}
	select {
	case <-started:
	default:
		t.Fatal("request did not reach server")
	}
}
