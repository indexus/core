package storage

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// handoffScenario is one handoff through both levels between two disks:
// a, aa and ab are written before the warm capture, b is born during it.
// Leaves aa and ab, then their parent a, flip zone by zone; b moves only
// with the region certificate. firstHalf ends after the per-zone flips,
// secondHalf reopens both disks and runs the region level to collection.
type handoffScenario struct {
	dir     string
	rows    int
	genesis causal.Genesis
	zones   map[string]protocol.ZoneKey
}

func newHandoffScenario(tb testing.TB, dir string, rows int) *handoffScenario {
	tb.Helper()
	h := &handoffScenario{dir: dir, rows: rows, zones: map[string]protocol.ZoneKey{}}
	for _, location := range []string{"a", "aa", "ab", "b"} {
		z, err := protocol.NewZoneKey("Demo000000000000", location)
		if err != nil {
			tb.Fatal(err)
		}
		h.zones[location] = z
	}
	return h
}

func (h *handoffScenario) open(tb testing.TB) (source, target *Store) {
	tb.Helper()
	var err error
	options := Options{NoSync: true}
	if source, err = OpenWithOptions(filepath.Join(h.dir, "s.db"), "D", "test", 1<<26, options); err != nil {
		tb.Fatal(err)
	}
	if target, err = OpenWithOptions(filepath.Join(h.dir, "t.db"), "J", "test", 1<<26, options); err != nil {
		tb.Fatal(err)
	}
	return source, target
}

func (h *handoffScenario) write(tb testing.TB, s *Store, location, prefix string) {
	tb.Helper()
	z := h.zones[location]
	for i := range h.rows {
		r := Record{Collection: z.Collection, Location: z.Location, ID: fmt.Sprintf("%s-%d", prefix, i), Metrics: []float64{float64(i)}}
		if _, err := s.Write(fmt.Sprintf("%s-%s-%s-%d", s.node, prefix, location, i), r); err != nil {
			tb.Fatal(err)
		}
	}
}

func (h *handoffScenario) zoneList(locations ...string) []protocol.ZoneKey {
	out := make([]protocol.ZoneKey, len(locations))
	for i, l := range locations {
		out[i] = h.zones[l]
	}
	return out
}

// flip freezes, stages, emits and installs zones, and gossips the transfers.
func (h *handoffScenario) flip(tb testing.TB, source, target *Store, zones []protocol.ZoneKey, activate bool) {
	tb.Helper()
	snaps, err := source.FreezeZones("op", zones)
	if err != nil {
		tb.Fatal(err)
	}
	if err = target.StageZones("op", "D", snaps); err != nil {
		tb.Fatal(err)
	}
	zts, err := source.EmitZoneTransfers("op", zones)
	if err != nil {
		tb.Fatal(err)
	}
	if err = target.InstallZones("op", zts); err != nil {
		tb.Fatal(err)
	}
	delta := causal.TopologyDelta{ZoneTransfers: zts}
	if activate {
		th, err := target.CausalHolder("j")
		if err != nil {
			tb.Fatal(err)
		}
		added := protocol.VNodeDescriptor{Name: "J", ID: h.zones["aa"].ID}
		delta.Activations = []causal.ActivationRecord{{VNode: added, Holder: th, Op: causal.Dot{Actor: th.Storage, Sequence: 1}, ZoneProof: []causal.ZoneRef{zones[0]}}}
	}
	if err = target.MergeCausal(delta); err != nil {
		tb.Fatal(err)
	}
	if err = source.MergeCausal(delta); err != nil {
		tb.Fatal(err)
	}
}

func (h *handoffScenario) firstHalf(tb testing.TB) {
	tb.Helper()
	source, target := h.open(tb)
	defer func() { source.Close(); target.Close() }()
	sh, _ := source.CausalHolder("d")
	th, _ := target.CausalHolder("j")
	root := protocol.VNodeDescriptor{Name: "D", ID: h.zones["aa"].ID}
	root.ID[0] ^= 128
	h.genesis = causal.Genesis{Cluster: "test", Holder: sh}
	for _, s := range []*Store{source, target} {
		if err := s.InitCausal(root, h.genesis); err != nil {
			tb.Fatal(err)
		}
	}
	for _, l := range []string{"a", "aa", "ab"} {
		h.write(tb, source, l, "base")
	}
	offer, err := source.CaptureCausal("op", h.genesis.Token(), th, causal.Region{})
	if err != nil {
		tb.Fatal(err)
	}
	progress, err := target.PreloadCausal(offer)
	if err != nil {
		tb.Fatal(err)
	}
	h.write(tb, source, "aa", "warm")
	h.write(tb, source, "b", "born")
	var ranges []MutationRange
	for _, snap := range offer.Snapshots {
		live, err := source.Snapshot(snap.Zone)
		if err != nil {
			tb.Fatal(err)
		}
		ranges = append(ranges, MutationRange{Zone: snap.Zone, After: progress[sealKey(snap.Zone)], Through: live.Seq})
	}
	batch, err := source.MutationsBatch(ranges)
	if err != nil {
		tb.Fatal(err)
	}
	if err = target.MirrorBatch("op", batch); err != nil {
		tb.Fatal(err)
	}
	h.flip(tb, source, target, h.zoneList("aa", "ab"), true)
	h.write(tb, target, "aa", "after")
	h.flip(tb, source, target, h.zoneList("a"), false)
}

func (h *handoffScenario) secondHalf(tb testing.TB) {
	tb.Helper()
	source, target := h.open(tb)
	defer func() { source.Close(); target.Close() }()
	offer, err := source.FreezeRegion("op")
	if err != nil {
		tb.Fatal(err)
	}
	if err = target.StageCausal(offer); err != nil {
		tb.Fatal(err)
	}
	zts, err := source.EmitZoneTransfers("op", h.zoneList("b"))
	if err != nil {
		tb.Fatal(err)
	}
	if err = target.MergeCausal(causal.TopologyDelta{ZoneTransfers: zts}); err != nil {
		tb.Fatal(err)
	}
	cert, err := source.EmitCausal("op")
	if err != nil {
		tb.Fatal(err)
	}
	if err = target.InstallCausal(cert); err != nil {
		tb.Fatal(err)
	}
	// The staged copies outlive the install transaction and go in batches.
	staged := func() (found bool) {
		_ = target.view(func(tx *Tx) error { found = tx.any(stagingRows("op")); return nil })
		return found
	}
	if !staged() {
		tb.Fatal("install dropped the staged copies in its own transaction")
	}
	if err = target.CollectTransferred("op"); err != nil {
		tb.Fatal(err)
	}
	if staged() {
		tb.Fatal("staged copies left after CollectTransferred")
	}
	if err = source.CompleteCausal("op"); err != nil {
		tb.Fatal(err)
	}
	if err = source.CollectTransferred("op"); err != nil {
		tb.Fatal(err)
	}
	// CompleteCausal also collects in the background; once the call above
	// has returned, that goroutine has nothing left to write. Let it end
	// before the disks close.
	if b, ok := tb.(*testing.B); ok {
		b.StopTimer()
		defer b.StartTimer()
	}
	time.Sleep(10 * time.Millisecond)
}

// BenchmarkHandoffZoneThenRegion times one whole handoff of four zones of
// 64 rows: capture, preload, mirror, three per-zone flips, then the region
// certificate, its install and the source collection.
func BenchmarkHandoffZoneThenRegion(b *testing.B) {
	for b.Loop() {
		b.StopTimer()
		h := newHandoffScenario(b, b.TempDir(), 64)
		b.StartTimer()
		h.firstHalf(b)
		h.secondHalf(b)
	}
}

// A whole handoff with the receiver's staged copies collected after the
// install, in batches (secondHalf checks both sides of the commit).
func TestHandoffDropsStagingAfterInstall(t *testing.T) {
	t.Parallel()
	h := newHandoffScenario(t, t.TempDir(), 8)
	h.firstHalf(t)
	h.secondHalf(t)
}
