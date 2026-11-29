package main

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// sharedLog lets the test read the log while the observer writes it.
type sharedLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *sharedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *sharedLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func eventuallyTrue(t *testing.T, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !done(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
	}
}

// contractingVNode answers the two views the observer reads. Its state is
// what the test sets: open transfers, items held, folds completed.
type contractingVNode struct {
	name               string
	open, items, folds atomic.Int64
}

func (v *contractingVNode) serve(t *testing.T) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("view") == "settlement" {
			fmt.Fprintf(w, `{"name":%q,"id":"00","joining":false,"frozen_transfers":[],"handoffs":{"open":{"count":%d}}}`, v.name, v.open.Load())
			return
		}
		share := 0.5
		if v.folds.Load() > 0 {
			share = 0 // it folded away: it holds no address any more
		}
		fmt.Fprintf(w, `{"storage":{"items":%d},"native_address_share":%g,"handoffs":{"folds":%d,"folds_aborted":0}}`, v.items.Load(), share, v.folds.Load())
	}))
	t.Cleanup(server.Close)
	return server.URL
}

func monitorsFile(t *testing.T, urls ...string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "monitors")
	if err := os.WriteFile(file, []byte(strings.Join(urls, "\n")), 0o644); err != nil {
		t.Fatal(err)
	}
	return file
}

// One vnode folds into the other while the observer watches. The log must
// end at rest with one serving vnode, one fold and the items that moved.
func TestContractionFollowsAFoldToRest(t *testing.T) {
	previous := client
	client = &http.Client{}
	defer func() { client = previous }()
	survivor, source := &contractingVNode{name: "survivor"}, &contractingVNode{name: "source"}
	survivor.items.Store(100)
	source.items.Store(50)
	source.open.Store(1)
	file := monitorsFile(t, survivor.serve(t), source.serve(t))

	var log sharedLog
	done := make(chan error, 1)
	go func() {
		done <- contraction(context.Background(), []string{"-every", "10ms", "-quiet", "150ms", "-max", "20s", file}, &log)
	}()
	eventuallyTrue(t, func() bool { return strings.Count(log.String(), "\n") >= 3 }) // header and two censuses
	survivor.items.Store(150)
	source.items.Store(0)
	source.folds.Store(1)
	source.open.Store(0)
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	lines := strings.Split(strings.TrimSpace(log.String()), "\n")
	if !strings.HasPrefix(lines[0], "# seconds moving serving machines folds aborted items moved_items") {
		t.Fatalf("header: %q", lines[0])
	}
	if first := strings.Fields(lines[1]); strings.Join(first[1:], " ") != "1 2 1 0 0 150 0" {
		t.Fatalf("first census: %q", lines[1])
	}
	if last := strings.Fields(lines[len(lines)-2]); strings.Join(last[1:], " ") != "0 1 1 1 0 150 50" {
		t.Fatalf("last census: %q", lines[len(lines)-2])
	}
	if verdict := lines[len(lines)-1]; !strings.HasPrefix(verdict, "at rest after ") {
		t.Fatalf("verdict: %q", verdict)
	}
}

// A fleet that never stops moving is reported as such when the limit passes,
// and a vnode whose metrics cannot be read is not counted as calm.
func TestContractionReportsAFleetStillMoving(t *testing.T) {
	previous := client
	client = &http.Client{}
	defer func() { client = previous }()
	busy := &contractingVNode{name: "busy"}
	busy.items.Store(10)
	busy.open.Store(2)
	var log bytes.Buffer
	args := []string{"-every", "10ms", "-quiet", "40ms", "-max", "120ms", monitorsFile(t, busy.serve(t))}
	if err := contraction(context.Background(), args, &log); err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(strings.TrimSpace(log.String()), "still moving after 0s") {
		t.Fatalf("verdict: %q", log.String())
	}

	blind := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("view") == "settlement" {
			fmt.Fprint(w, `{"name":"blind","id":"00","joining":false,"frozen_transfers":[],"handoffs":{"open":{"count":0}}}`)
			return
		}
		http.Error(w, "no metrics", http.StatusInternalServerError)
	}))
	defer blind.Close()
	log.Reset()
	args = []string{"-every", "10ms", "-quiet", "40ms", "-max", "120ms", monitorsFile(t, blind.URL)}
	if err := contraction(context.Background(), args, &log); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(log.String(), " unknown\n") || strings.Contains(log.String(), "at rest") {
		t.Fatalf("an unreadable fleet was taken for calm: %q", log.String())
	}
}
