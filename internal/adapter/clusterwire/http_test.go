package clusterwire

import (
	"context"
	"errors"
	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/cluster"
	"github.com/indexus/go-indexus-core/internal/mesh"
	"net/http/httptest"
	"testing"
)

func TestRefusalRetainsIdentityAndCausalKnowledge(t *testing.T) {
	for _, refusal := range []error{cluster.ErrMissingData, cluster.ErrConflict, cluster.ErrWrongCluster, causal.ErrConflict, causal.ErrDependency} {
		t.Run(refusal.Error(), func(t *testing.T) {
			server := httptest.NewServer(&Handler{Mesh: func(context.Context, mesh.Request) (mesh.Response, error) {
				return mesh.Response{Knowledge: mesh.Knowledge{Genesis: causal.Genesis{Cluster: "test"}}}, refusal
			}})
			defer server.Close()
			client := Client{}
			response, err := client.Exchange(context.Background(), server.URL, mesh.Request{Kind: "exchange"})
			if !errors.Is(err, refusal) || response.Knowledge.Genesis.Cluster != "test" {
				t.Fatalf("lost refusal or knowledge: %v %+v", err, response)
			}
			if errors.Is(err, errors.New("unrelated")) {
				t.Fatal("unknown error matched refusal")
			}
		})
	}
}

// A missing metadata reference must reach the sender even on an RPC refusal;
// the sender retries with full facts only after this explicit pre-dispatch miss.
func TestKnowledgeReferenceMissSurvivesRPCRefusal(t *testing.T) {
	version := causal.Digest{1, 2, 3}
	server := httptest.NewServer(&Handler{Mesh: func(_ context.Context, request mesh.Request) (mesh.Response, error) {
		if request.KnowledgeVersion != version || request.KnownKnowledge != version || request.Knowledge != nil {
			t.Error("metadata reference changed in transit")
		}
		return mesh.Response{NeedKnowledge: true}, causal.ErrDependency
	}})
	defer server.Close()
	response, err := (&Client{}).Exchange(context.Background(), server.URL, mesh.Request{Kind: "exchange", KnowledgeVersion: version, KnownKnowledge: version})
	if !errors.Is(err, causal.ErrDependency) || !response.NeedKnowledge {
		t.Fatalf("lost explicit cache miss: response=%+v err=%v", response, err)
	}
}
