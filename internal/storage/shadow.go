package storage

import (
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
