package mesh

import (
	"context"
	"crypto/sha256"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/replication/convergent"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

const (
	KindFallbackWrite  = "fallback-write"
	KindFallbackRepair = "fallback-repair"
)

func toConvergentVersion(e storage.FallbackEntry) convergent.Version {
	dig := e.Digest
	if dig == ([32]byte{}) {
		dig = sha256.Sum256([]byte(e.Record.ID))
	}
	return convergent.Version{
		ID:      e.Record.ID,
		Ver:     e.Ver,
		Deleted: e.Record.Deleted,
		Digest:  dig,
		Dot: convergent.Dot{
			Incarnation: convergent.Incarnation(e.DotIncarnation),
			Counter:     e.DotCounter,
		},
	}
}

func fallbackWins(a, b storage.FallbackEntry) bool {
	return convergent.Wins(toConvergentVersion(a), toConvergentVersion(b))
}

func (s *Service) handleFallback(request Request) (Response, error) {
	var out Response
	switch request.Kind {
	case KindFallbackWrite:
		if request.Record == nil || request.RequestID == "" {
			return out, causal.ErrConflict
		}
		z, err := tree.NewZoneKey(request.Record.Collection, request.Record.Location)
		if err != nil {
			return out, err
		}
		var baseSeq uint64
		if request.Owner.Valid() && request.Owner != s.Self {
			if seq, ok, err := s.Store.ShadowSeq(request.Owner, z); err == nil && ok {
				baseSeq = seq
			}
		}
		entry, err := s.Store.ApplyFallback(request.RequestID, *request.Record, baseSeq, 0)
		if err != nil {
			return out, err
		}
		out.FallbackEntry = &entry
		return out, nil
	case KindFallbackRepair:
		applied, err := s.Store.MergeFallback(request.Zone, request.FallbackEntries, fallbackWins)
		out.AppliedCount = applied
		return out, err
	}
	return out, causal.ErrConflict
}

// RepairFallback ships pending fallback writes for z to its owner and clears
// them locally once the owner has durably merged them.
func (s *Service) RepairFallback(ctx context.Context, owner causal.Holder, z tree.ZoneKey) error {
	entries, err := s.Store.FallbackEntries(z)
	if err != nil || len(entries) == 0 {
		return err
	}
	if _, err := s.call(ctx, owner.Host, Request{Kind: KindFallbackRepair, Zone: z, FallbackEntries: entries}); err != nil {
		return err
	}
	ids := make([]string, len(entries))
	for i, e := range entries {
		ids[i] = e.RequestID
	}
	return s.Store.AckFallback(z, ids)
}
