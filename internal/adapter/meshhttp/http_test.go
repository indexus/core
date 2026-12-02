package meshhttp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/metrics"
	"github.com/indexus/go-indexus-core/internal/storage"
)

func TestRefusalRetainsMembershipControlEnvelope(t *testing.T) {
	for _, refusal := range []error{storage.ErrMissingData, storage.ErrConflict, storage.ErrWrongCluster, causal.ErrConflict, causal.ErrDependency} {
		t.Run(refusal.Error(), func(t *testing.T) {
			server := httptest.NewServer(&Handler{Mesh: func(context.Context, mesh.Request) (mesh.Response, error) {
				return mesh.Response{Membership: &mesh.MembershipReply{Packet: mesh.MembershipPacket{Body: &mesh.MembershipEnvelope{Genesis: causal.Genesis{Cluster: "test"}}}}}, refusal
			}})
			defer server.Close()
			client := Client{}
			response, err := client.Exchange(context.Background(), server.URL, mesh.Request{Kind: "membership"})
			if !errors.Is(err, refusal) || response.Membership == nil || response.Membership.Packet.Body == nil || response.Membership.Packet.Body.Genesis.Cluster != "test" {
				t.Fatalf("lost refusal or membership: %v %+v", err, response)
			}
			if errors.Is(err, errors.New("unrelated")) {
				t.Fatal("unknown error matched refusal")
			}
		})
	}
}

// A missing metadata reference must reach the sender even on an RPC refusal;
// the sender retries with full facts only after this explicit pre-dispatch miss.
func TestMembershipReferenceMissSurvivesRPCRefusal(t *testing.T) {
	version := causal.Digest{1, 2, 3}
	server := httptest.NewServer(&Handler{Mesh: func(_ context.Context, request mesh.Request) (mesh.Response, error) {
		if request.Membership == nil || request.Membership.Version != version || request.Membership.Known != version || request.Membership.Body != nil {
			t.Error("metadata reference changed in transit")
		}
		return mesh.Response{Membership: &mesh.MembershipReply{NeedBody: true}}, causal.ErrDependency
	}})
	defer server.Close()
	response, err := (&Client{}).Exchange(context.Background(), server.URL, mesh.Request{Kind: "membership", Membership: &mesh.MembershipPacket{Version: version, Known: version}})
	if !errors.Is(err, causal.ErrDependency) || response.Membership == nil || !response.Membership.NeedBody {
		t.Fatalf("lost explicit cache miss: response=%+v err=%v", response, err)
	}
}

func TestMeshRefusalIsCountedAtBothEnds(t *testing.T) {
	const kind = "install-zone"
	receiver, sender := metrics.Handled(kind), metrics.Sent(kind)
	beforeReceiver, beforeSender := receiver.Errors.Load(), sender.Errors.Load()
	server := httptest.NewServer(&Handler{Mesh: func(context.Context, mesh.Request) (mesh.Response, error) {
		return mesh.Response{}, storage.ErrConflict
	}})
	defer server.Close()
	_, err := (&Client{}).Exchange(context.Background(), server.URL, mesh.Request{Kind: kind})
	if !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("received %v", err)
	}
	if receiver.Errors.Load()-beforeReceiver != 1 || sender.Errors.Load()-beforeSender != 1 {
		t.Fatal("both sides must count the same refused RPC")
	}
}

func TestMembershipJSONBytesCountOutgoingEnvelopes(t *testing.T) {
	version := causal.Digest{1}
	full := mesh.MembershipPacket{Version: version, Body: &mesh.MembershipEnvelope{}}
	delta := full
	delta.Base = causal.Digest{2}
	for _, tc := range []struct {
		name    string
		packet  mesh.MembershipPacket
		counter *atomic.Int64
	}{
		{"full", full, &metrics.Gossip.FullJSONBytes},
		{"delta", delta, &metrics.Gossip.DeltaJSONBytes},
		{"reference", mesh.MembershipPacket{Version: version}, &metrics.Gossip.ReferenceJSONBytes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := mesh.Request{Kind: mesh.KindMembership, Membership: &tc.packet}
			reply := mesh.Response{Membership: &mesh.MembershipReply{Packet: tc.packet}}
			server := httptest.NewServer(&Handler{Mesh: func(context.Context, mesh.Request) (mesh.Response, error) { return reply, nil }})
			defer server.Close()
			start := tc.counter.Load()
			if _, err := (&Client{}).Exchange(context.Background(), server.URL, req); err != nil {
				t.Fatal(err)
			}
			requestBytes, err := json.Marshal(req)
			if err != nil {
				t.Fatal(err)
			}
			responseBytes, err := json.Marshal(meshEnvelope{Response: reply})
			if err != nil {
				t.Fatal(err)
			}
			// The server's JSON encoder also writes a trailing newline.
			want := len(requestBytes) + len(responseBytes) + 1
			if got := tc.counter.Load() - start; got != int64(want) {
				t.Fatalf("got %d outgoing bytes, want %d", got, want)
			}
		})
	}
}

// SUM-WIRE-1: a summary poll travels in IXS1 and gives the poller what the
// host answered; a refusal still travels in JSON.
func TestSummaryPollTravelsInIXS1(t *testing.T) {
	holder := causal.Endpoint{Owner: causal.Owner{VNode: "v", Storage: "s"}, Host: "https://h:1", Epoch: 3}
	answer := mesh.Response{
		SummaryStatus: &mesh.SummaryStatus{Holder: holder, Epoch: 3, Revision: 9},
		Contributions: []mesh.Contribution{
			{Epoch: 3, Holder: holder, Collection: "c", Location: "AB", Metrics: []float64{1.5, -2}, Revision: 4, Generation: 2, Count: 7, Exact: "AB"},
			{Epoch: 3, Holder: holder, Collection: "c", Location: "AC", Revision: 5, Generation: 2, Count: 1, Exact: "ACx", Digest: "d"},
		},
		SummaryMore: true,
	}
	var refuse error
	var contentType string
	server := httptest.NewServer(&Handler{Mesh: func(context.Context, mesh.Request) (mesh.Response, error) { return answer, refuse }})
	defer server.Close()
	client := Client{HTTP: &http.Client{Transport: roundTripRecorder{server.Client().Transport, &contentType}}}
	got, err := client.Exchange(context.Background(), server.URL, mesh.Request{Kind: mesh.KindSummaryGet})
	if err != nil || contentType != mesh.SummaryWire {
		t.Fatalf("answer in %q: %v", contentType, err)
	}
	if !reflect.DeepEqual(got, answer) {
		t.Fatalf("got %+v\nwant %+v", got, answer)
	}
	refuse = storage.ErrConflict
	if _, err := client.Exchange(context.Background(), server.URL, mesh.Request{Kind: mesh.KindSummaryGet}); !errors.Is(err, storage.ErrConflict) || contentType == mesh.SummaryWire {
		t.Fatalf("refusal in %q: %v", contentType, err)
	}
}

type roundTripRecorder struct {
	next        http.RoundTripper
	contentType *string
}

func (r roundTripRecorder) RoundTrip(req *http.Request) (*http.Response, error) {
	response, err := r.next.RoundTrip(req)
	if err == nil {
		*r.contentType = response.Header.Get("Content-Type")
	}
	return response, err
}
