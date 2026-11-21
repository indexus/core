package storage

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

func TestGranularRegionFenceSurvivesReopenBeforeConsolidation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "source")
	source := openTestData(t, path, "D")
	defer func() { source.Close() }()
	holder, _ := source.CausalHolder("source")
	genesis := causal.Genesis{Cluster: "test", Holder: holder}
	receiver := openTestData(t, filepath.Join(t.TempDir(), "target"), "J")
	defer receiver.Close()
	for _, store := range []*Store{source, receiver} {
		if err := store.InitCausal(protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, genesis); err != nil {
			t.Fatal(err)
		}
	}
	r := Record{Collection: "Demo000000000000", Location: "aa", ID: "seed", Metrics: []float64{1}}
	if _, err := source.Write("seed", r); err != nil {
		t.Fatal(err)
	}
	target, _ := receiver.CausalHolder("target")
	offer, err := source.BeginCausal(context.Background(), "op", genesis.Token(), target, causal.Region{})
	if err != nil || !offer.Granular || len(offer.Snapshots) != 0 {
		t.Fatalf("begin materialised regional payload: %v", err)
	}
	if _, err := source.FreezeRegion("op"); !errors.Is(err, ErrNotReady) {
		t.Fatalf("region fenced with an uncopied zone: %v", err)
	}
	if _, err := source.EmitCausal("op"); !errors.Is(err, ErrNotReady) {
		t.Fatalf("untransferred region emitted: %v", err)
	}
	if _, err := source.Write("still-writable", r); err != nil {
		t.Fatalf("failed closure froze pending data: %v", err)
	}
	zone, _ := protocol.NewZoneKey(r.Collection, r.Location)
	keys := []protocol.ZoneKey{zone}
	snaps, err := source.FreezeZones("op", keys)
	if err != nil {
		t.Fatal(err)
	}
	offer.Snapshots = snaps
	if _, err := receiver.PreloadCausal(offer); err != nil {
		t.Fatal(err)
	}
	if err := receiver.StageZones("op", "D", snaps); err != nil {
		t.Fatal(err)
	}
	proofs, err := source.EmitZoneTransfers("op", keys)
	if err != nil {
		t.Fatal(err)
	}
	if err := receiver.InstallZones("op", proofs); err != nil {
		t.Fatal(err)
	}
	if _, err := source.FreezeRegion("op"); !errors.Is(err, ErrNotReady) {
		t.Fatalf("region fenced before install ACK: %v", err)
	}
	if err := source.AckZoneInstalls("op", keys); err != nil {
		t.Fatal(err)
	}
	if _, err := source.FreezeRegion("op"); err != nil {
		t.Fatal(err)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	source, err = OpenWithOptions(path, "D", "test", 1<<26, Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	r.Location = "ab" // No per-zone fence: only the regional fence can refuse it.
	if _, err := source.Write("must-refuse-after-restart", r); !errors.Is(err, ErrFrozen) {
		t.Fatalf("restart reopened authority: %v", err)
	}
	state, err := source.CausalState()
	if err != nil || !state.Transfers["op"].Frozen || !state.Transfers["op"].Granular {
		t.Fatalf("fence not durable: %v", err)
	}
	snaps, err = source.FreezeZones("op", keys)
	if err != nil || len(snaps) != 1 || len(snaps[0].Records) != 1 {
		t.Fatalf("cannot resume frozen lot: %v", err)
	}
}

// Paged closure keeps rowsMu holds bounded to 512-zone pages so concurrent live
// writes on the receiver interleave with StageCausal instead of waiting behind
// one monolithic region-wide digest scan, while preserving exact digest checks.
func TestPagedStageCausalAllowsConcurrentWritesAndRejectsBadDigest(t *testing.T) {
	t.Parallel()
	const count = 4096
	source := openTestData(t, filepath.Join(t.TempDir(), "source"), "D")
	defer source.Close()
	receiver := openTestData(t, filepath.Join(t.TempDir(), "target"), "J")
	defer receiver.Close()
	sh, _ := source.CausalHolder("source")
	th, _ := receiver.CausalHolder("target")
	genesis := causal.Genesis{Cluster: "test", Holder: sh}
	root := protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}
	for _, store := range []*Store{source, receiver} {
		if err := store.InitCausal(root, genesis); err != nil {
			t.Fatal(err)
		}
	}
	zones := make([]protocol.ZoneKey, count)
	if err := source.update(func(tx *Tx) error {
		for i := range count {
			r := Record{Collection: "Demo000000000000", Location: fmt.Sprintf("a%03x", i), ID: "seed", Metrics: []float64{1}}
			w, err := newWriteRequest(fmt.Sprintf("seed-%d", i), r)
			if err != nil {
				return err
			}
			var out writeOutcome
			if err := source.applyWrite(tx, w, &out); err != nil {
				return err
			}
			if out.refuse != nil {
				return out.refuse
			}
			zones[i] = w.zone
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	offer, err := source.BeginCausal(context.Background(), "op", genesis.Token(), th, causal.Region{})
	if err != nil {
		t.Fatal(err)
	}
	for start := 0; start < count; start += 256 {
		batch := zones[start:min(start+256, count)]
		snaps, err := source.FreezeZones("op", batch)
		if err != nil {
			t.Fatal(err)
		}
		part := offer
		part.Snapshots = snaps
		if _, err := receiver.PreloadCausal(part); err != nil {
			t.Fatal(err)
		}
		seals := make([]ZoneSeal, len(snaps))
		for i, snap := range snaps {
			if seals[i], err = snap.Seal(); err != nil {
				t.Fatal(err)
			}
		}
		if err := receiver.CertifyZones("op", sh.VNode, seals); err != nil {
			t.Fatal(err)
		}
		zts, err := source.EmitZoneTransfers("op", batch)
		if err != nil {
			t.Fatal(err)
		}
		if err := receiver.InstallZones("op", zts); err != nil {
			t.Fatal(err)
		}
		if err := source.AckZoneInstalls("op", batch); err != nil {
			t.Fatal(err)
		}
	}
	// Activate receiver so it can accept live writes on installed zone 0.
	activation := causal.TopologyDelta{Activations: []causal.ActivationRecord{{
		VNode: protocol.VNodeDescriptor{Name: "J", ID: zones[0].ID}, Holder: th,
		Op: causal.Dot{Actor: th.Storage, Sequence: 1}, ZoneProof: []causal.ZoneRef{zones[0]},
	}}}
	if err := receiver.MergeCausal(activation); err != nil {
		t.Fatal(err)
	}
	if _, err := source.FreezeRegion("op"); err != nil {
		t.Fatal(err)
	}
	sealed, err := source.SealCausalRegion("op")
	if err != nil {
		t.Fatal(err)
	}
	// A tampered digest must still be rejected with ErrConflict.
	bad := sealed
	bad.Certificate.DataDigest[0] ^= 0xff
	if err := receiver.StageCausal(bad); !errors.Is(err, ErrConflict) {
		t.Fatalf("tampered digest accepted: %v", err)
	}
	// Run continuous live writes on receiver concurrently with StageCausal.
	stop := make(chan struct{})
	var writes atomic.Int64
	var maxWriteNS atomic.Int64
	writerDone := make(chan error, 1)
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				writerDone <- nil
				return
			default:
			}
			t0 := time.Now()
			r := Record{Collection: zones[0].Collection, Location: zones[0].Location, ID: fmt.Sprintf("live-%d", i), Metrics: []float64{float64(i)}}
			if _, err := receiver.Write(r.ID, r); err != nil {
				writerDone <- err
				return
			}
			d := time.Since(t0).Nanoseconds()
			for cur := maxWriteNS.Load(); d > cur && !maxWriteNS.CompareAndSwap(cur, d); cur = maxWriteNS.Load() {
			}
			writes.Add(1)
		}
	}()
	before := writes.Load()
	stageStart := time.Now()
	if err := receiver.StageCausal(sealed); err != nil {
		close(stop)
		t.Fatal(err)
	}
	stageTook := time.Since(stageStart)
	after := writes.Load()
	close(stop)
	if err := <-writerDone; err != nil {
		t.Fatal(err)
	}
	t.Logf("StageCausal(4096 zones)=%v concurrent_writes_during=%d max_write=%v", stageTook, after-before, time.Duration(maxWriteNS.Load()))
	cert, err := source.EmitCausal("op")
	if err != nil {
		t.Fatal(err)
	}
	if err := receiver.InstallCausal(cert); err != nil {
		t.Fatal(err)
	}
	if err := source.CompleteCausal("op"); err != nil {
		t.Fatal(err)
	}
	// Verify every live write survived regional consolidation.
	snap, err := receiver.Snapshot(zones[0])
	if err != nil {
		t.Fatal(err)
	}
	if got := int64(len(snap.Records)); got != 1+writes.Load() {
		t.Fatalf("zone 0 has %d records after consolidation, want %d", got, 1+writes.Load())
	}
}
