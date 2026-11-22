package storage

import (
	"bytes"
	"errors"
	"testing"

	"github.com/indexus/go-indexus-core/internal/protocol"
)

func testFallbackWinner(a, b FallbackEntry) bool {
	if a.Ver != b.Ver {
		return a.Ver > b.Ver
	}
	if a.Record.Deleted != b.Record.Deleted {
		return a.Record.Deleted
	}
	return bytes.Compare(a.Digest[:], b.Digest[:]) < 0
}

func TestFallbackApplyMergeAndAck(t *testing.T) {
	_, owner, replica, _ := openShadowTestStores(t)
	z, err := protocol.NewZoneKey("collection-00000", "ef")
	if err != nil {
		t.Fatal(err)
	}

	// Owner writes k1 at seq 1.
	r1 := Record{Collection: "collection-00000", Location: "ef", ID: "k1", Metrics: []float64{10}}
	if _, _, _, err := owner.ApplyRecord("req-owner-1", r1); err != nil {
		t.Fatal(err)
	}

	// Owner refuses fallback for its own zone.
	if _, err := owner.ApplyFallback("req-fb-own", r1, 1, 0); !errors.Is(err, ErrConflict) {
		t.Fatalf("owner fallback: got %v, want ErrConflict", err)
	}

	// Replica accepts fallback writes for k1 (higher Ver=2) and k2 (new key).
	r1New := Record{Collection: "collection-00000", Location: "ef", ID: "k1", Metrics: []float64{42}}
	e1, err := replica.ApplyFallback("req-fb-1", r1New, 1, 1<<20)
	if err != nil || e1.Ver != 2 || e1.DotCounter != 1 {
		t.Fatalf("ApplyFallback e1: entry=%+v err=%v", e1, err)
	}
	// Idempotent on requestID replay.
	e1Replay, err := replica.ApplyFallback("req-fb-1", r1New, 1, 1<<20)
	if err != nil || e1Replay.DotCounter != e1.DotCounter || e1Replay.Ver != e1.Ver {
		t.Fatalf("ApplyFallback replay: %+v vs %+v, err=%v", e1Replay, e1, err)
	}

	r2 := Record{Collection: "collection-00000", Location: "ef", ID: "k2", Metrics: []float64{7}}
	if _, err := replica.ApplyFallback("req-fb-2", r2, 1, 1<<20); err != nil {
		t.Fatal(err)
	}

	// Fallback rows stay invisible to live reads/inventory on the replica.
	if snap, err := replica.Snapshot(z); err != nil || len(snap.Records) != 0 {
		t.Fatalf("fallback leaked to Snapshot: %+v err=%v", snap, err)
	}

	// Capacity cap is enforced.
	if _, err := replica.ApplyFallback("req-fb-over", r2, 1, 1); !errors.Is(err, ErrDataCapacity) {
		t.Fatalf("fallback cap: got %v, want ErrDataCapacity", err)
	}

	// Repair: merge fallback entries onto owner, idempotent on retry.
	entries, err := replica.FallbackEntries(z)
	if err != nil || len(entries) != 2 {
		t.Fatalf("FallbackEntries: len=%d err=%v", len(entries), err)
	}
	applied, err := owner.MergeFallback(z, entries, testFallbackWinner)
	if err != nil || applied != 2 {
		t.Fatalf("MergeFallback: applied=%d err=%v", applied, err)
	}
	appliedAgain, err := owner.MergeFallback(z, entries, testFallbackWinner)
	if err != nil || appliedAgain != 0 {
		t.Fatalf("MergeFallback retry: applied=%d err=%v", appliedAgain, err)
	}

	snap, err := owner.Snapshot(z)
	if err != nil || len(snap.Records) != 2 {
		t.Fatalf("owner Snapshot after repair: %+v err=%v", snap, err)
	}

	// AckFallback clears confirmed entries on the replica.
	if err := replica.AckFallback(z, []string{"req-fb-1", "req-fb-2"}); err != nil {
		t.Fatal(err)
	}
	entries, err = replica.FallbackEntries(z)
	if err != nil || len(entries) != 0 {
		t.Fatalf("FallbackEntries after ack: len=%d err=%v", len(entries), err)
	}
}
