package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

func TestCompactReceiptsPreserveOldResultsAcrossHandoffAndRestart(t *testing.T) {
	source := openTestData(t, filepath.Join(t.TempDir(), "source.db"), "D")
	targetPath := filepath.Join(t.TempDir(), "target.db")
	target := openTestData(t, targetPath, "J")
	defer func() { source.Close(); target.Close() }()
	sh, err := source.CausalHolder("source")
	if err != nil {
		t.Fatal(err)
	}
	th, err := target.CausalHolder("target")
	if err != nil {
		t.Fatal(err)
	}
	root := protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}
	genesis := causal.Genesis{Cluster: "test", Holder: sh}
	for _, s := range []*Store{source, target} {
		if err := s.InitCausal(root, genesis); err != nil {
			t.Fatal(err)
		}
	}
	var original []Mutation
	for i := 0; i < 3; i++ {
		record := Record{Collection: "Demo000000000000", Location: "aa", ID: "same-row", Metrics: []float64{float64(i)}, Deleted: i == 2}
		m, err := source.Write(fmt.Sprintf("request-%d", i), record)
		if err != nil {
			t.Fatal(err)
		}
		original = append(original, m)
	}
	zone, err := recordZone(original[0].Record)
	if err != nil {
		t.Fatal(err)
	}
	check := func(s *Store) {
		t.Helper()
		before, err := s.Snapshot(zone)
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range original {
			got, previous, applied, err := s.ApplyRecord(want.RequestID, want.Record)
			if err != nil || applied || previous != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("replay changed original result: got=%+v want=%+v applied=%v previous=%v err=%v", got, want, applied, previous, err)
			}
			changed := want.Record
			changed.Metrics = []float64{999}
			if _, applied, err := s.Apply(want.RequestID, changed); !errors.Is(err, ErrConflict) || applied {
				t.Fatalf("conflicting retry: applied=%v err=%v", applied, err)
			}
		}
		after, err := s.Snapshot(zone)
		if err != nil || !reflect.DeepEqual(before, after) {
			t.Fatal("old retry changed the live tombstone, sequence or receipts")
		}
	}
	check(source)
	offer, err := source.PrepareCausal("move", genesis.Token(), th, causal.Region{})
	if err != nil {
		t.Fatal(err)
	}
	if err := target.StageCausal(offer); err != nil {
		t.Fatal(err)
	}
	// Mirror overlap must validate each historical digest, not the latest value.
	if err := target.Mirror("move", zone, original); err != nil {
		t.Fatal(err)
	}
	forged := original[0]
	forged.Record.Metrics = []float64{999}
	if err := target.Mirror("move", zone, []Mutation{forged}); !errors.Is(err, ErrSequence) {
		t.Fatalf("forged overlap accepted: %v", err)
	}
	if err := emitAllZoneTransfers(source, "move"); err != nil {
		t.Fatal(err)
	}
	cert, err := source.EmitCausal("move")
	if err != nil {
		t.Fatal(err)
	}
	if err := target.InstallCausal(cert); err != nil {
		t.Fatal(err)
	}
	activation := causal.ActivationRecord{VNode: protocol.VNodeDescriptor{Name: "J", ID: protocol.ID{128}}, Holder: th, Op: causal.Dot{Actor: th.Storage, Sequence: 1}, Proof: []causal.Token{{Certificate: cert.Digest(), Index: 0}}}
	if err := target.MergeCausal(causal.TopologyDelta{Activations: []causal.ActivationRecord{activation}}); err != nil {
		t.Fatal(err)
	}
	check(target)
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	target = openTestData(t, targetPath, "J")
	check(target)
}

func TestCompactReceiptEncodingDoesNotScaleWithOldValue(t *testing.T) {
	for _, dimensions := range []int{1, 256, 4096} {
		t.Run(fmt.Sprint(dimensions), func(t *testing.T) {
			m := Mutation{RequestID: "request", Seq: 1, Record: Record{Collection: "Demo000000000000", Location: "aa", ID: "row", Metrics: make([]float64, dimensions)}}
			for i := range m.Record.Metrics {
				m.Record.Metrics[i] = float64(i) + 0.125
			}
			receipt := requestReceipt(m, digest(m.Record))
			compact, err := json.Marshal(receipt)
			if err != nil {
				t.Fatal(err)
			}
			expanded, err := json.Marshal(struct {
				Digest   [32]byte
				Mutation Mutation
			}{receipt.Digest, m})
			if err != nil {
				t.Fatal(err)
			}
			if len(compact) >= len(expanded) {
				t.Fatalf("receipt grew: compact=%d original=%d", len(compact), len(expanded))
			}
			if len(compact) > 256 {
				t.Fatalf("receipt scales with value: %d bytes", len(compact))
			}
			t.Logf("dimensions=%d compact=%d expanded=%d reduction=%.1f%%", dimensions, len(compact), len(expanded), 100*(1-float64(len(compact))/float64(len(expanded))))
		})
	}
}

func TestCompactReceiptSealRejectsInvalidIdentity(t *testing.T) {
	m := Mutation{RequestID: "request", Seq: 1, Record: Record{Collection: "Demo000000000000", Location: "aa", ID: "row"}}
	zone, err := recordZone(m.Record)
	if err != nil {
		t.Fatal(err)
	}
	for _, change := range []string{"zone", "sequence", "zero-sequence", "digest", "request"} {
		t.Run(change, func(t *testing.T) {
			r := requestReceipt(m, digest(m.Record))
			switch change {
			case "zone":
				r.Location = "ab"
			case "sequence":
				r.Seq = 2
			case "zero-sequence":
				r.Seq = 0
			case "digest":
				r.Digest = [32]byte{}
			case "request":
				r.RequestID = ""
			}
			if _, err := (Snapshot{Zone: zone, Seq: 1, Records: []Record{m.Record}, Requests: []RequestReceipt{r}}).Seal(); !errors.Is(err, ErrConflict) {
				t.Fatalf("invalid %s accepted: %v", change, err)
			}
		})
	}
}
