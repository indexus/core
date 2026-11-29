package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func foldMonitor(t *testing.T, held *atomic.Bool, status int) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/debug/folds" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
		if status != http.StatusOK {
			http.Error(w, "refused", status)
			return
		}
		held.Store(r.URL.Query().Get("held") == "true")
		if held.Load() {
			_, _ = w.Write([]byte(`{"name":"vnode","held":true}`))
			return
		}
		_, _ = w.Write([]byte(`{"name":"vnode","held":false}`))
	}))
	t.Cleanup(server.Close)
	return server
}

// A hold reaches every vnode, skips an empty slot and reports who answered.
func TestFoldsHoldAndReleaseEveryMonitor(t *testing.T) {
	previous := client
	client = &http.Client{}
	defer func() { client = previous }()
	var first, second atomic.Bool
	a, b := foldMonitor(t, &first, http.StatusOK), foldMonitor(t, &second, http.StatusOK)
	empty := httptest.NewServer(http.NotFoundHandler())
	empty.Close() // its port now refuses connections, like a slot with no vnode
	mons := []string{a.URL, b.URL, empty.URL}

	answered, err := setFoldsHeld(context.Background(), mons, true)
	if err != nil || answered != 2 || !first.Load() || !second.Load() {
		t.Fatalf("hold: answered=%d first=%v second=%v err=%v", answered, first.Load(), second.Load(), err)
	}
	answered, err = setFoldsHeld(context.Background(), mons, false)
	if err != nil || answered != 2 || first.Load() || second.Load() {
		t.Fatalf("release: answered=%d first=%v second=%v err=%v", answered, first.Load(), second.Load(), err)
	}
}

// A vnode that does not confirm leaves the cluster in an unknown state.
func TestFoldsHoldFailsWhenAVNodeDoesNotConfirm(t *testing.T) {
	previous := client
	client = &http.Client{}
	defer func() { client = previous }()
	var held, ignored atomic.Bool
	ok := foldMonitor(t, &held, http.StatusOK)
	production := foldMonitor(t, &ignored, http.StatusNotFound) // endpoint not served
	file := filepath.Join(t.TempDir(), "monitors")
	if err := os.WriteFile(file, []byte(ok.URL+"\n"+production.URL+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	err := folds(context.Background(), []string{"hold", file})
	if err == nil || !strings.Contains(err.Error(), "not confirmed") {
		t.Fatalf("an unconfirmed hold passed: %v", err)
	}
	if err := folds(context.Background(), []string{"pause", file}); err == nil {
		t.Fatal("an unknown action passed")
	}
}
