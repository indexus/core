package storage

import (
	"context"
	"errors"

	"github.com/indexus/go-indexus-core/internal/tree"
)

// HandoffGrain selects a subregion from row metadata, including its empty
// space so future inserts reach the new receiver. Zone and byte budgets are
// advisory: concurrent writes still enter BeginCausal's migration set.
// Identical point IDs cannot be separated geometrically and are left intact.
func (s *Store) HandoffGrain(ctx context.Context, region tree.Region, maxZones int, maxBytes int64) (tree.Region, error) {
	if !region.Valid() || maxZones < 1 || maxBytes < 1 {
		return region, ErrConflict
	}
	for {
		if err := ctx.Err(); err != nil {
			return region, err
		}
		var sample []tree.ID
		var totalBytes int64
		oversized := false
		err := s.scanZonePages(zonePages{size: 512, rows: rowsMeta, within: region.Contains}, func(tx *Tx, z tree.ZoneKey, rows []*row) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			_, size, err := zoneBytesOf(tx, liveZone(z), rows)
			if err != nil {
				return err
			}
			sample = append(sample, z.ID)
			if size > maxBytes-totalBytes {
				oversized = true
			} else {
				totalBytes += size
			}
			if len(sample) > maxZones || oversized {
				return errGrainSampleFull
			}
			return nil
		})
		if err != nil && !errors.Is(err, errGrainSampleFull) {
			return region, err
		}
		if len(sample) <= maxZones && !oversized {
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
			// All sampled IDs coincide. Their full point isolates this
			// indivisible group from every other possible address, including
			// keys beyond the bounded sample. Never return a large parent.
			return tree.Point(sample[0]), nil
		}

		region.Mask[bestByte] |= bestBit
		region.Value[bestByte] |= sample[0][bestByte] & bestBit
	}
}

var errGrainSampleFull = errors.New("handoff grain sample full")
