package storage

import (
	"context"
	"errors"
	"strings"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// Shadow copies (convergent replication, step 2,
// docs/design/convergent-replication-wiring.md). A member of R(z) other than
// the owner stages the owner's zones as a handoff receiver does, under a
// session that is never certified or installed: Prepare for the first copy,
// MirrorBatch for each mutation after it, the staged sequence as progress.
//
// SHADOW-1: staged rows never answer a read, enter an aggregate or make a
// zone writable; only the inventory of live rows does. Shadow sessions are
// also not pending transfers: a fold may start with them on disk.
// SHADOW-2: the mirror refuses a gap, so a shadow zone is a prefix of the
// owner's history.
const shadowPrefix = "shadow:"

// ShadowSession is the session a replica stages owner's zones under, one per
// owner disk.
func ShadowSession(owner causal.Holder) string { return shadowPrefix + owner.Storage }

func isShadow(session string) bool { return strings.HasPrefix(session, shadowPrefix) }

// PreloadShadow stages the first copy of owner's zones, keeping a copy and its
// progress already there. It returns each zone's staged sequence.
func (s *Store) PreloadShadow(owner causal.Holder, snaps []Snapshot) (map[string]uint64, error) {
	return s.Prepare(ShadowSession(owner), owner.VNode, snaps)
}

// MirrorShadow applies owner's mutations after the staged sequence of each
// zone, refusing a gap.
func (s *Store) MirrorShadow(owner causal.Holder, batch []ZoneMutations) error {
	return s.MirrorBatch(ShadowSession(owner), batch)
}

// ShadowSeq is the sequence through which this disk holds owner's zone z;
// ok is false when it holds no copy.
func (s *Store) ShadowSeq(owner causal.Holder, z protocol.ZoneKey) (seq uint64, ok bool, err error) {
	err = s.view(func(tx *Tx) error {
		t, _, e := stagedFrom(tx, ShadowSession(owner), z, owner.VNode)
		if e == ErrNotReady {
			return nil
		}
		if e != nil {
			return e
		}
		seq, ok = t.seq(tx), true
		return nil
	})
	return seq, ok, err
}

// ZoneSeq is a zone and the sequence of its last mutation.
type ZoneSeq struct {
	Zone protocol.ZoneKey
	Seq  uint64
}

// OwnedSeqs are the zones this disk may write, with their sequences: what a
// replica's copies are compared with. It reads inventoryPage zones per
// transaction and no payloads, as InventoryRegion does.
func (s *Store) OwnedSeqs() ([]ZoneSeq, error) {
	var out []ZoneSeq
	var from *protocol.ZoneKey
	for {
		done := false
		err := s.view(func(tx *Tx) error {
			n := 0
			err := s.eachInventoryZoneFrom(context.Background(), tx, nil, from, 0, nil, rowsNone, func(z protocol.ZoneKey, _ []*row) error {
				if from != nil && z.Collection == from.Collection && z.Location == from.Location {
					return nil
				}
				if n == inventoryPage {
					return errInventoryPage
				}
				out = append(out, ZoneSeq{Zone: z, Seq: liveZone(z).seq(tx)})
				n++
				zone := z
				from = &zone
				return nil
			})
			if errors.Is(err, errInventoryPage) {
				return nil
			}
			done = err == nil
			return err
		})
		if err != nil || done {
			return out, err
		}
	}
}

// ShadowSeqs are the sequences of owner's zones this disk holds copies of;
// a zone without a copy is absent.
func (s *Store) ShadowSeqs(owner causal.Holder, zones []protocol.ZoneKey) (map[string]uint64, error) {
	out := make(map[string]uint64, len(zones))
	err := s.view(func(tx *Tx) error {
		for _, z := range zones {
			t, _, err := stagedFrom(tx, ShadowSession(owner), z, owner.VNode)
			if err == ErrNotReady {
				continue
			}
			if err != nil {
				return err
			}
			out[sealKey(z)] = t.seq(tx)
		}
		return nil
	})
	return out, err
}
