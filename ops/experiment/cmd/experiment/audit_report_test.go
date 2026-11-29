package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

// A second audit of the same run, after the contraction, keeps the first
// report: it reads the same ledger and writes under its own name.
func TestAuditWritesANamedSecondReport(t *testing.T) {
	previous := client
	client = &http.Client{}
	defer func() { client = previous }()
	out := t.TempDir()
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/issue/token":
			_, _ = w.Write([]byte(`{"token":"test"}`))
		case "/records":
			_, _ = w.Write([]byte(`{"records":[{"id":"w0","location":"L"}]}`))
		case "/metrics":
			_, _ = w.Write([]byte(`{"handoffs":{"open":{"count":0}},"joining":false}`))
		case "/ownership":
			_, _ = w.Write([]byte(`{"C":{"only":{}}}`))
		case "/set":
			_, _ = w.Write([]byte(`{"set":{"L":{"count":1}}}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer node.Close()
	monitors := filepath.Join(out, "monitors")
	if err := os.WriteFile(monitors, []byte(node.URL), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(out, "acked.jsonl"), []byte("{\"c\":\"C\",\"l\":\"L\",\"i\":\"w0\"}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	args := []string{"-targets", node.URL, "-monitors-file", monitors, "-issuer", node.URL, "-out", out, "-settle", "3s"}
	if err := audit(context.Background(), args); err != nil {
		t.Fatal(err)
	}
	first, err := os.ReadFile(filepath.Join(out, "audit.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := audit(context.Background(), append(args, "-report", "audit-after-contraction.json")); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(out, "audit-after-contraction.json"))
	if err != nil {
		t.Fatal(err)
	}
	var second auditReport
	if err := json.Unmarshal(raw, &second); err != nil || !second.Pass || second.Acked != 1 {
		t.Fatalf("second report: %+v, %v", second, err)
	}
	if kept, err := os.ReadFile(filepath.Join(out, "audit.json")); err != nil || string(kept) != string(first) {
		t.Fatalf("the first report changed: %v", err)
	}
}
