package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
	"github.com/indexus/go-indexus-core/internal/zonelog"
)

const DefaultInventoryPageBytes = 1 << 20
const MaxInventoryRPCBytes = 32 << 20

var (
	ErrReadChanged           = fmt.Errorf("%w: inventory changed during paginated read", ErrNotReady)
	ErrInventoryItemTooLarge = errors.New("inventory item exceeds RPC response limit")
)

// InventoryCursor addresses canonical stored keys, never their geometric ID.
// EndOfZone distinguishes an empty zone from a record whose ID is empty.
// Watermark identifies the committed snapshot, including any offline rewrite
// epoch; no transaction is retained.
type InventoryCursor struct {
	Collection string
	Location   string
	RecordID   string
	Watermark  uint64
	EndOfZone  bool
}
type InventoryPageRequest struct {
	After       *InventoryCursor
	ByteLimit   int
	MetricsOnly bool // Project metrics before retaining or transmitting opaque content.
	// Delegated reads a referred successor directly, without bouncing an
	// incomplete regional install back to its source. It includes installed
	// points and frozen outgoing copies, and returns further successors.
	// This is a read mode, never a cached permission to write.
	Delegated bool `json:",omitzero"`
}
type InventoryPage struct {
	Next      *InventoryCursor
	Watermark uint64
	Done      bool
	// Referrals belongs to the same snapshot as the rows. The mesh carries
	// it in Response.Referrals, not inside the cursor/page wire metadata.
	Referrals []causal.Holder `json:"-"`
}

func inventoryQueryRegion(query *tree.ZoneKey) tree.Region {
	if query == nil {
		return tree.Region{}
	}
	return tree.PrefixRegion(*query)
}

func containsInventoryQuery(query *tree.ZoneKey, z tree.ZoneKey) bool {
	return query == nil || query.Collection == z.Collection && (query.Location == "@" || strings.HasPrefix(z.Location, query.Location))
}

// CausalInventoryPage reads one bounded page after rechecking all completeness
// guards. A mutation between pages invalidates the cursor and the entire read.
// A single row may exceed the soft page budget, but never the hard RPC bound.
func (s *Store) CausalInventoryPage(ctx context.Context, query *tree.ZoneKey, request InventoryPageRequest) ([]Snapshot, InventoryPage, error) {
	if err := ctx.Err(); err != nil {
		return nil, InventoryPage{}, err
	}
	if query != nil {
		canonical, err := tree.NewZoneKey(query.Collection, query.Location)
		if err != nil {
			return nil, InventoryPage{}, err
		}
		query = &canonical
	}
	limit := request.ByteLimit
	if limit <= 0 || limit > DefaultInventoryPageBytes {
		limit = DefaultInventoryPageBytes
	}
	var out []Snapshot
	var page InventoryPage
	err := s.view(func(tx *Tx) error {
		page.Watermark = uint64(tx.ID())
		var control *causalSnapshot
		var err error
		gate := s.readableIn
		if request.Delegated {
			control, err = s.delegatedInventorySnapshot(tx, inventoryQueryRegion(query))
			gate = s.relayReadableIn
		} else {
			control, err = s.completeInventorySnapshot(ctx, tx, inventoryQueryRegion(query))
		}
		if err != nil {
			return err
		}
		page.Referrals, err = inventoryReferrals(tx, control, inventoryQueryRegion(query))
		if err != nil {
			return err
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		after := request.After
		var from *tree.ZoneKey
		behind := ""
		if after != nil {
			if after.Watermark != page.Watermark {
				return ErrReadChanged
			}
			zone, err := tree.NewZoneKey(after.Collection, after.Location)
			if err != nil || zone.Collection != after.Collection || zone.Location != after.Location || !containsInventoryQuery(query, zone) || after.EndOfZone && after.RecordID != "" {
				return ErrReadChanged
			}
			from, behind = &zone, after.RecordID
			if !after.EndOfZone {
				if r, err := tx.record(zone, behind); err != nil || r == nil {
					return errors.Join(err, ErrReadChanged)
				}
			}
		}
		used := 0
		var last *InventoryCursor
		var snapshot Snapshot
		open, resumed, stopped := false, false, false
		overhead := 0
		// finish closes the zone being read: a zone with no row left on this
		// page is still listed once, so an empty zone is not lost.
		finish := func() {
			if !open {
				return
			}
			open = false
			if len(snapshot.Records) > 0 {
				out = append(out, snapshot)
			} else if !resumed {
				if used+overhead > limit && last != nil {
					stopped = true
					return
				}
				out = append(out, snapshot)
				used += overhead
				last = &InventoryCursor{Collection: snapshot.Zone.Collection, Location: snapshot.Zone.Location, Watermark: page.Watermark, EndOfZone: true}
			}
		}
		first := true
		err = tx.walk(query, from, behind, !request.MetricsOnly, func(zone tree.ZoneKey, r *row) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if r == nil {
				if finish(); stopped {
					return false, nil
				}
				resumed = false
				if first && after != nil {
					if zone != *from {
						return false, ErrReadChanged
					}
					if after.EndOfZone {
						first = false
						return true, errSkipZone
					}
					resumed = true
				}
				first = false
				if err := gate(tx, control, zone); err != nil {
					if errors.Is(err, ErrNotOwner) || errors.Is(err, ErrNotReady) {
						return true, errSkipZone
					}
					return false, err
				}
				snapshot = Snapshot{Zone: zone, Seq: liveZone(zone).seq(tx), Records: []Record{}}
				metadata, err := json.Marshal(snapshot)
				if err != nil {
					return false, err
				}
				overhead, open = len(metadata)+1, true
				return true, nil
			}
			if r.size > MaxInventoryRPCBytes {
				return false, ErrInventoryItemTooLarge
			}
			var record Record
			cost := r.size + 1
			if request.MetricsOnly {
				record = *r.record
				record.Payload = nil
				projected, err := json.Marshal(record)
				if err != nil {
					return false, err
				}
				cost = len(projected) + 1
			}
			if len(snapshot.Records) == 0 {
				cost += overhead
			}
			if used+cost > limit && last != nil {
				if len(snapshot.Records) > 0 {
					out = append(out, snapshot)
				}
				open, stopped = false, true
				return false, nil
			}
			if !request.MetricsOnly {
				record = *r.record
			}
			snapshot.Records = append(snapshot.Records, record)
			used += cost
			last = &InventoryCursor{Collection: zone.Collection, Location: zone.Location, RecordID: r.id, Watermark: page.Watermark}
			return true, nil
		})
		if err != nil {
			return err
		}
		if first && after != nil {
			return ErrReadChanged
		}
		if finish(); stopped {
			page.Next = last
			return nil
		}
		page.Done = true
		return nil
	})
	if err != nil {
		return nil, InventoryPage{}, err
	}
	return out, page, nil
}

// Revision is the last commit visible to a new reader (zonelog's seq).
// It is a conservative invalidation key: unrelated metadata commits can cause
// extra work, but unchanged storage cannot hide a committed data mutation.
func (s *Store) Revision() (uint64, error) {
	return read(s, func(tx *Tx) (uint64, error) { return uint64(tx.ID()), nil })
}

// CompareLocations orders locations as a paged read visits them (the store's
// key order), for checking that a cursor moves forward.
func CompareLocations(a, b string) int { return zonelog.CompareLocations(a, b) }
