package indexus

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
)

func TestContentPayloadRoundTrip(t *testing.T) {
	want := json.RawMessage(`{"type":"pixels","bytes":"AAE/|:=="}`)
	item := Item{Collection: "demo", Location: "a", Id: "pixels", Metrics: []float64{1, 2}, Payload: want}
	got, ok := ParseContent(item.Content())
	if !ok || !bytes.Equal(got.Payload, want) {
		t.Fatalf("payload lost: %s", item.Content())
	}
}

func TestCanonicalContentReadFiltersDeletesAndChecksBudget(t *testing.T) {
	n := newNodeOn(t, 64)
	for _, location := range []string{"a", "ab", "b"} {
		if err := n.New(&Item{Collection: "demo", Location: location, Id: "pixels", Metrics: []float64{7}, Payload: json.RawMessage(`{"tree":"AQ=="}`)}, "@", nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := n.Delete(&Item{Collection: "demo", Location: "a", Id: "pixels"}, "@", nil); err != nil {
		t.Fatal(err)
	}
	rows, err := n.GetRecordsContext(context.Background(), "demo", "a", 10)
	if err != nil || len(rows) != 1 || rows[0].Location != "ab" || !bytes.Equal(rows[0].Payload, []byte(`{"tree":"AQ=="}`)) {
		t.Fatalf("read: %+v %v", rows, err)
	}
	if _, err := n.GetRecordsContext(context.Background(), "demo", "@", 1); err == nil {
		t.Fatal("accepted partial inventory over budget")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := n.GetRecordsContext(ctx, "demo", "@", 10); err == nil {
		t.Fatal("ignored cancellation")
	}
}
