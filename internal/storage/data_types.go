package storage

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/indexus/go-indexus-core/internal/protocol"
)

var (
	ErrAborted      = errors.New("cluster transaction was durably aborted")
	ErrRhoDiverged  = protocol.ErrRhoDiverged
	ErrConflict     = errors.New("cluster operation conflicts with committed state")
	ErrNotReady     = errors.New("cluster transaction is not ready")
	ErrWrongCluster = errors.New("wrong cluster identity")
)

// Topology is the persisted view representation. View rebuilds the indexes and
// verifies its digest; callers cannot smuggle an inconsistent Active/ID map.
type Topology struct {
	Generation uint64
	Digest     [32]byte
	Active     []protocol.VNodeDescriptor
}

func encodeView(v *protocol.View) Topology {
	return Topology{v.Generation, v.Digest, append([]protocol.VNodeDescriptor(nil), v.Active...)}
}
func (t Topology) View() (*protocol.View, error) {
	v, err := protocol.NewViewFrom(t.Generation, t.Active)
	if err != nil {
		return nil, err
	}
	if v.Len() == 0 || v.Digest != t.Digest {
		return nil, fmt.Errorf("invalid topology digest or empty active set")
	}
	return v, nil
}

// ZoneSeal describes immutable source bytes at its durable freeze watermark.
// Digest covers canonical snapshot plus mirror through Seq, including tombstones.
type ZoneSeal struct {
	Zone   protocol.ZoneKey
	Seq    uint64
	Digest [32]byte
	Items  int64
	Bytes  int64
}

type Receipt struct {
	Source string
	Target string
	Seal   ZoneSeal
}

func digest(v any) [32]byte             { b, _ := json.Marshal(v); return sha256.Sum256(b) }
func sealKey(z protocol.ZoneKey) string { return z.Collection + "\x00" + z.Location }
func canonicalSeal(z ZoneSeal) error {
	actual, err := protocol.NewZoneKey(z.Zone.Collection, z.Zone.Location)
	if err != nil {
		return err
	}
	if actual.ID != z.Zone.ID || z.Items < 0 || z.Bytes < 0 || z.Digest == ([32]byte{}) {
		return fmt.Errorf("invalid zone seal")
	}
	return nil
}
