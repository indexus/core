package storage

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// unitFixture is a unit in transfer between two stores, as the mesh drives
// it: copied zone by zone, frozen, sealed, installed.
type unitFixture struct {
	t              testing.TB
	source, target *Store
	id             causal.TransferID
	copied         map[tree.ZoneKey]ZoneSeal
	spool          map[tree.ZoneKey]Snapshot
}

func unitRecord(location, id string) Record {
	return Record{Collection: "Demo000000000000", Location: location, ID: id, Metrics: []float64{1}, Payload: []byte(`"` + id + `"`)}
}

func mustWrite(t testing.TB, s *Store, request string, r Record) {
	t.Helper()
	if _, err := s.Write(request, r); err != nil {
		t.Fatalf("write %s: %v", request, err)
	}
}

// admitUnit carves region from input and takes the target's ticket.
func admitUnit(t testing.TB, source, target *Store, input causal.Digest, region tree.Region) *unitFixture {
	t.Helper()
	to, err := target.Endpoint(target.node)
	if err != nil {
		t.Fatal(err)
	}
	op, err := source.BeginCausalUnit(input, to, region)
	if err != nil {
		t.Fatal(err)
	}
	c, err := target.ReserveCausal(op.Cession)
	if err != nil {
		t.Fatal(err)
	}
	if err = source.BindCausal(c.ID, c.Ticket); err != nil {
		t.Fatal(err)
	}
	if op, _, err = source.LoadCausalTransfer(c.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = target.PreloadCausal(op); err != nil {
		t.Fatal(err)
	}
	if err = source.ConfirmCausal(c.ID); err != nil {
		t.Fatal(err)
	}
	return &unitFixture{t: t, source: source, target: target, id: c.ID, copied: map[tree.ZoneKey]ZoneSeal{}, spool: map[tree.ZoneKey]Snapshot{}}
}

func (u *unitFixture) region() tree.Region {
	u.t.Helper()
	op, _, err := u.source.LoadCausalTransfer(u.id)
	if err != nil {
		u.t.Fatal(err)
	}
	return op.Cession.Region
}

// copy sends these zones to the spool, as they are now.
func (u *unitFixture) copy(zones []tree.ZoneKey) {
	u.t.Helper()
	for len(zones) > 0 {
		snaps, err := u.source.Snapshots(context.Background(), zones, 1<<20)
		if err != nil || len(snaps) == 0 {
			u.t.Fatalf("read %d zones: %d snapshots, %v", len(zones), len(snaps), err)
		}
		for _, snap := range snaps {
			seal, err := snap.Seal()
			if err != nil {
				u.t.Fatal(err)
			}
			u.copied[snap.Zone], u.spool[snap.Zone] = seal, snap
		}
		zones = zones[len(snaps):]
	}
}

func (u *unitFixture) copyAll() {
	u.t.Helper()
	zones, err := u.source.UnitZones(context.Background(), u.region())
	if err != nil {
		u.t.Fatal(err)
	}
	u.copy(zones)
}

func (u *unitFixture) freeze() {
	u.t.Helper()
	if _, err := u.source.ForceFreezeRegion(u.id); err != nil {
		u.t.Fatal(err)
	}
}

// seal copies again what the freeze found changed, then seals.
func (u *unitFixture) seal() causal.Cession {
	u.t.Helper()
	for range 3 {
		c, stale, err := u.source.SealUnit(context.Background(), u.id, u.copied)
		if err != nil {
			u.t.Fatal(err)
		}
		if len(stale) == 0 {
			return c
		}
		u.copy(stale)
	}
	u.t.Fatal("the frozen unit kept changing")
	return causal.Cession{}
}

func (u *unitFixture) spooled() []UnitZone {
	u.t.Helper()
	snaps := make([]Snapshot, 0, len(u.spool))
	for _, snap := range u.spool {
		snaps = append(snaps, snap)
	}
	return prepared(u.t, snaps)
}

func prepared(t testing.TB, snaps []Snapshot) []UnitZone {
	t.Helper()
	out := make([]UnitZone, len(snaps))
	for i, snap := range snaps {
		var err error
		if out[i], err = PrepareUnitZone(snap); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

// finish freezes, seals, installs and completes the unit.
func (u *unitFixture) finish() causal.Cession {
	u.t.Helper()
	u.freeze()
	c := u.seal()
	if err := u.target.InstallUnit(c, u.spooled()); err != nil {
		u.t.Fatal(err)
	}
	if err := u.source.CompleteCausal(u.id); err != nil {
		u.t.Fatal(err)
	}
	return c
}

func zoneOf(t testing.TB, r Record) tree.ZoneKey {
	t.Helper()
	z, err := recordZone(r)
	if err != nil {
		t.Fatal(err)
	}
	return z
}

// The whole content of a unit follows it: records, tombstones, sequences and
// the receipts of acknowledged requests. Nothing is kept per zone.
func TestUnitMovesContentAndReceiptsInOneInstall(t *testing.T) {
	source, target, genesis := ticketStores(t)
	var zones []tree.ZoneKey
	for i := range 40 {
		r := unitRecord(fmt.Sprintf("a%02d", i), "one")
		mustWrite(t, source, fmt.Sprintf("w%d", i), r)
		zones = append(zones, zoneOf(t, r))
	}
	mustWrite(t, source, "second", unitRecord("a00", "two"))
	gone := unitRecord("a01", "one")
	gone.Deleted = true
	mustWrite(t, source, "delete", gone)
	before := map[tree.ZoneKey]Snapshot{}
	for _, z := range zones {
		snap, err := source.Snapshot(z)
		if err != nil {
			t.Fatal(err)
		}
		before[z] = snap
	}

	unit := admitUnit(t, source, target, genesis.Right().ID, tree.Region{})
	unit.copyAll()
	c := unit.finish()

	for _, z := range zones {
		after, err := target.Snapshot(z)
		if err != nil {
			t.Fatal(err)
		}
		want, _ := before[z].Seal()
		if got, err := after.Seal(); err != nil || got != want {
			t.Fatalf("zone %s: installed seal %+v, source seal %+v (%v)", z.Location, got, want, err)
		}
	}
	for _, s := range []*Store{source, target} {
		if states, err := s.TransferZones(unit.id); err != nil || len(states) != 0 {
			t.Fatalf("%s keeps %d zone states for a unit (%v)", s.node, len(states), err)
		}
	}
	// An acknowledged request replayed at the new owner gets its first answer.
	replay, err := target.Write("w7", unitRecord("a07", "one"))
	if err != nil || replay.Seq != 1 {
		t.Fatalf("the receipt of w7 did not follow its zone: %+v %v", replay, err)
	}
	if _, err = target.Write("new", unitRecord("a07", "new")); err != nil {
		t.Fatalf("the installed zone is not writable: %v", err)
	}
	if _, err = source.Write("late", unitRecord("a07", "late")); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("the source still writes a ceded zone: %v", err)
	}
	state, err := target.CausalState()
	if err != nil || len(state.Permissions.Native) != 1 || state.Permissions.Native[0].Region != c.Region {
		t.Fatalf("target rights %+v (%v)", state.Permissions.Native, err)
	}

	// The collection drops the ceded rows and forgets the transfer.
	if err = source.CollectTransferred(unit.id); err != nil {
		t.Fatal(err)
	}
	if left, err := source.UnitZones(context.Background(), c.Region); err != nil || len(left) != 0 {
		t.Fatalf("the source keeps %d ceded zones (%v)", len(left), err)
	}
	if _, found, _ := source.LoadCausalTransfer(unit.id); found {
		t.Fatal("the collected unit is still in the control state")
	}
}

// A write and a zone born between the copy and the freeze are both carried:
// the seal refuses a copy that is not the frozen content and names them.
func TestSealUnitNamesWhatChangedSinceTheCopy(t *testing.T) {
	source, target, genesis := ticketStores(t)
	for i := range 8 {
		mustWrite(t, source, fmt.Sprintf("w%d", i), unitRecord(fmt.Sprintf("a%02d", i), "one"))
	}
	unit := admitUnit(t, source, target, genesis.Right().ID, tree.Region{})
	if _, _, err := source.SealUnit(context.Background(), unit.id, unit.copied); !errors.Is(err, ErrNotReady) {
		t.Fatalf("a unit was sealed before its freeze: %v", err)
	}
	unit.copyAll()

	written, born := unitRecord("a03", "later"), unitRecord("b00", "born")
	mustWrite(t, source, "later", written)
	mustWrite(t, source, "born", born)
	unit.freeze()
	if _, err := source.Write("frozen", unitRecord("a03", "frozen")); !errors.Is(err, ErrFrozen) {
		t.Fatalf("a frozen unit took a write: %v", err)
	}
	if snap, err := source.Snapshot(zoneOf(t, written)); err != nil || len(snap.Records) != 2 {
		t.Fatalf("a frozen unit is not readable: %d records, %v", len(snap.Records), err)
	}

	_, stale, err := source.SealUnit(context.Background(), unit.id, unit.copied)
	if err != nil {
		t.Fatal(err)
	}
	want := []tree.ZoneKey{zoneOf(t, written), zoneOf(t, born)}
	if len(stale) != 2 || !(stale[0] == want[0] && stale[1] == want[1] || stale[0] == want[1] && stale[1] == want[0]) {
		t.Fatalf("stale zones %v, want %v", stale, want)
	}
	if op, _, _ := source.LoadCausalTransfer(unit.id); op.Phase != causal.TransferSealed {
		t.Fatalf("a refused seal moved the phase to %d", op.Phase)
	}
	c := unit.seal()
	if err = target.InstallUnit(c, unit.spooled()); err != nil {
		t.Fatal(err)
	}
	for _, r := range []Record{written, born} {
		snap, err := target.Snapshot(zoneOf(t, r))
		if err != nil || !slices.ContainsFunc(snap.Records, func(got Record) bool { return reflect.DeepEqual(got, r) }) {
			t.Fatalf("%s did not reach the target: %+v %v", r.ID, snap.Records, err)
		}
	}
}

// The install takes the unit's content or nothing: a zone missing, altered
// or added is refused and leaves the target as it was.
func TestInstallUnitRefusesAnotherContent(t *testing.T) {
	source, target, genesis := ticketStores(t)
	for i := range 6 {
		mustWrite(t, source, fmt.Sprintf("w%d", i), unitRecord(fmt.Sprintf("a%02d", i), "one"))
	}
	unit := admitUnit(t, source, target, genesis.Right().ID, tree.Region{})
	unit.copyAll()
	unit.freeze()
	c := unit.seal()

	var snaps []Snapshot
	for _, snap := range unit.spool {
		snaps = append(snaps, snap)
	}
	altered := append([]Snapshot(nil), snaps...)
	altered[0].Records = append([]Record(nil), altered[0].Records...)
	altered[0].Records[0].Payload = []byte(`"other"`)
	for name, content := range map[string][]Snapshot{"missing": snaps[1:], "altered": altered, "twice": append(snaps[:1:1], snaps...)} {
		if err := target.InstallUnit(c, prepared(t, content)); !errors.Is(err, ErrSequence) {
			t.Fatalf("%s content installed: %v", name, err)
		}
	}
	if _, err := target.Write("early", unitRecord("a00", "early")); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("a refused install gave the right: %v", err)
	}
	if snap, err := target.Snapshot(snaps[0].Zone); err != nil || len(snap.Records) != 0 {
		t.Fatalf("a refused install wrote %d records (%v)", len(snap.Records), err)
	}
	if err := target.InstallUnit(c, prepared(t, snaps)); err != nil {
		t.Fatal(err)
	}
	// A repeated install, even without the content, is the same acknowledgement.
	if err := target.InstallUnit(c, nil); err != nil {
		t.Fatalf("a repeated install: %v", err)
	}
	if err := source.CompleteCausal(unit.id); err != nil {
		t.Fatal(err)
	}
}

// A unit is a prefix of a right: the rest stays at the source and takes
// writes while the unit is frozen. Sent deepest first, the units of one right
// merge again at the target into that right.
func TestUnitsCarveARightPieceByPiece(t *testing.T) {
	source, target, genesis := ticketStores(t)
	var records []Record
	for i := range 120 {
		r := unitRecord(fmt.Sprintf("a%03d", i), "one")
		mustWrite(t, source, fmt.Sprintf("w%d", i), r)
		records = append(records, r)
	}
	ctx := context.Background()
	whole := genesis.Right().Region
	moved, units := 0, 0
	for ; ; units++ {
		right, found, err := source.DeepestRight(whole)
		if err != nil {
			t.Fatal(err)
		}
		if !found {
			break
		}
		region, _, err := source.HandoffGrainBytes(ctx, right.Region, 1<<30, 4<<10)
		if err != nil {
			t.Fatal(err)
		}
		unit := admitUnit(t, source, target, right.ID, region)
		unit.copyAll()
		unit.freeze()
		if units == 0 {
			// Only the unit is frozen: the rest of the right is written.
			for _, r := range records {
				z := zoneOf(t, r)
				_, err := source.Write("again-"+r.Location, unitRecord(r.Location, "again"))
				if inside := region.Contains(z.ID); inside && !errors.Is(err, ErrFrozen) || !inside && err != nil {
					t.Fatalf("zone %s, in the frozen unit: %v, wrote: %v", r.Location, inside, err)
				}
			}
		}
		unit.finish()
		moved += len(unit.spool)
		if err = source.CollectTransferred(unit.id); err != nil {
			t.Fatal(err)
		}
		state, err := target.CausalState()
		if err != nil || len(state.Permissions.Native) > 96 {
			t.Fatalf("the target holds %d rights after %d units (%v)", len(state.Permissions.Native), units+1, err)
		}
	}
	if units < 4 || moved != len(records) {
		t.Fatalf("%d zones moved in %d units, want %d zones in several units", moved, units, len(records))
	}
	state, err := target.CausalState()
	if err != nil || len(state.Permissions.Native) != 1 || state.Permissions.Native[0].Region != whole {
		t.Fatalf("the units did not merge into the right they came from: %d rights (%v)", len(state.Permissions.Native), err)
	}
	if state, err = source.CausalState(); err != nil || len(state.Permissions.Native) != 0 || len(state.Transfers) != 0 {
		t.Fatalf("the source keeps %d rights and %d transfers (%v)", len(state.Permissions.Native), len(state.Transfers), err)
	}
	for _, r := range records {
		if snap, err := target.Snapshot(zoneOf(t, r)); err != nil || len(snap.Records) == 0 {
			t.Fatalf("zone %s is empty at the target (%v)", r.Location, err)
		}
	}
}
