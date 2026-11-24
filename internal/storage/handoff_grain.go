package storage

import (
	"context"
	"errors"

	"github.com/indexus/go-indexus-core/internal/tree"
)

// HandoffGrain selects a subregion using keys only. Unlike a set of existing
// zones, a subregion delegates its empty space too: subsequent inserts can go
// straight to its receiver. The count is an advisory target, not a freeze or a
// snapshot; concurrent writes are still captured by BeginCausal's MigrationSet.
// Identical point IDs cannot be separated geometrically and are left intact.
func (s *Store) HandoffGrain(ctx context.Context, region tree.Region, limit int) (tree.Region, error) {
	if !region.Valid() || limit < 1 {
		return region, ErrConflict
	}
	for {
		var sample []tree.ID
		err := s.scanZonePages(zonePages{size: 512, rows: rowsNone}, func(_ *Tx, z tree.ZoneKey, _ []*row) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if !region.Contains(z.ID) {
				return nil
			}
			sample = append(sample, z.ID)
			if len(sample) > limit {
				return errGrainSampleFull
			}
			return nil
		})
		if err != nil && !errors.Is(err, errGrainSampleFull) {
			return region, err
		}
		if len(sample) <= limit {
			return region, nil
		}
		// A balanced sample bit bounds subdivision depth without assuming any
		// particular location encoding, collection prefix or key distribution.
		bestByte, bestBit, bestBalance := 0, byte(0), 0
		for i := range region.Mask {
			for bit := byte(128); bit != 0; bit >>= 1 {
				if region.Mask[i]&bit != 0 {
					continue
				}
				ones := 0
				for _, id := range sample {
					if id[i]&bit != 0 {
						ones++
					}
				}
				if balance := min(ones, len(sample)-ones); balance > bestBalance {
					bestByte, bestBit, bestBalance = i, bit, balance
				}
			}
		}
		if bestBit == 0 {
			return region, nil
		}
		region.Mask[bestByte] |= bestBit
		region.Value[bestByte] |= sample[0][bestByte] & bestBit
	}
}

var errGrainSampleFull = errors.New("handoff grain sample full")
