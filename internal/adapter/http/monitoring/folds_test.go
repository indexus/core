package monitoring

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

type foldService struct {
	statusService
	held *bool
}

func (s foldService) HoldColdFolds(held bool) { *s.held = held }
func (s foldService) ColdFoldsHeld() bool     { return *s.held }

func foldsCall(t *testing.T, h *Handler, method, target string) (int, bool) {
	t.Helper()
	out := httptest.NewRecorder()
	h.server.Handler.ServeHTTP(out, httptest.NewRequest(method, target, nil))
	var doc struct{ Held bool }
	if out.Code == http.StatusOK {
		if err := json.Unmarshal(out.Body.Bytes(), &doc); err != nil {
			t.Fatal(err)
		}
	}
	return out.Code, doc.Held
}

// The hold endpoint changes the node, so only an experiment serves it.
func TestFoldsEndpointIsServedToExperimentsOnly(t *testing.T) {
	held := false
	production := NewHttpHandler("", foldService{held: &held}, "test")
	if code, _ := foldsCall(t, production, http.MethodPost, "/debug/folds?held=true"); code != http.StatusNotFound || held {
		t.Fatalf("a production node served the hold: code=%d held=%v", code, held)
	}

	t.Setenv("INDEXUS_EXPERIMENT_FOLDS", "1")
	h := NewHttpHandler("", foldService{held: &held}, "test")
	if code, reported := foldsCall(t, h, http.MethodPost, "/debug/folds?held=true"); code != http.StatusOK || !reported || !held {
		t.Fatalf("hold: code=%d reported=%v held=%v", code, reported, held)
	}
	if code, reported := foldsCall(t, h, http.MethodGet, "/debug/folds"); code != http.StatusOK || !reported {
		t.Fatalf("read: code=%d reported=%v", code, reported)
	}
	if code, _ := foldsCall(t, h, http.MethodPost, "/debug/folds?held=maybe"); code != http.StatusBadRequest || !held {
		t.Fatalf("a malformed request changed the hold: code=%d held=%v", code, held)
	}
	if code, reported := foldsCall(t, h, http.MethodPost, "/debug/folds?held=false"); code != http.StatusOK || reported || held {
		t.Fatalf("release: code=%d reported=%v held=%v", code, reported, held)
	}
	plain := NewHttpHandler("", statusService{}, "test")
	if code, _ := foldsCall(t, plain, http.MethodGet, "/debug/folds"); code != http.StatusServiceUnavailable {
		t.Fatalf("a service without folds answered %d", code)
	}
}
