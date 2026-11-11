package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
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
}
type InventoryPage struct {
	Next      *InventoryCursor
	Watermark uint64
	Done      bool
}

func containsInventoryQuery(query *protocol.ZoneKey, z protocol.ZoneKey) bool {
	return query == nil || query.Collection == z.Collection && (query.Location == "@" || strings.HasPrefix(z.Location, query.Location))
}

// CausalInventoryPage reads one bounded page after rechecking all completeness
// guards. A mutation between pages invalidates the cursor and the entire read.
// A single row may exceed the soft page budget, but never the hard RPC bound.
func (s *Store) CausalInventoryPage(ctx context.Context, query *protocol.ZoneKey, request InventoryPageRequest) ([]Snapshot, InventoryPage, error) {
	if err := ctx.Err(); err != nil {
		return nil, InventoryPage{}, err
	}
	if query != nil {
		canonical, err := protocol.NewZoneKey(query.Collection, query.Location)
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
	err := s.db.View(func(tx *bolt.Tx) error {
		watermark, err := inventoryWatermark(tx)
		if err != nil {
			return err
		}
		page.Watermark = watermark
		control, err := s.completeInventorySnapshot(ctx, tx)
		if err != nil {
			return err
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		live := tx.Bucket(liveBucket)
		cursor := live.Cursor()
		var key, value []byte
		after := request.After
		if after != nil {
			if after.Watermark != page.Watermark {
				return ErrReadChanged
			}
			zone, err := protocol.NewZoneKey(after.Collection, after.Location)
			if err != nil || zone.Collection != after.Collection || zone.Location != after.Location || !containsInventoryQuery(query, zone) || after.EndOfZone && after.RecordID != "" {
				return ErrReadChanged
			}
			wanted := zoneBytes(zone)
			key, value = cursor.Seek(wanted)
			if !bytes.Equal(key, wanted) || value != nil || live.Bucket(key) == nil {
				return ErrReadChanged
			}
			if after.EndOfZone {
				key, value = cursor.Next()
			}
		} else if query != nil {
			start := []byte(query.Collection + "\x00")
			if query.Location != "@" {
				start = append(start, query.Location...)
			}
			key, value = cursor.Seek(start)
		} else {
			key, value = cursor.First()
		}
		used := 0
		var last *InventoryCursor
		stop := func() error { page.Next = last; return nil }
		for ; key != nil; key, value = cursor.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			if value != nil {
				return fmt.Errorf("invalid live zone bucket")
			}
			zone, err := decodeZoneKey(key)
			if err != nil {
				return err
			}
			if !containsInventoryQuery(query, zone) {
				if query != nil {
					break
				}
				continue
			}
			if err = s.writableIn(control, zone); err != nil {
				if errors.Is(err, ErrNotOwner) || errors.Is(err, ErrNotReady) {
					continue
				}
				return err
			}
			bucket := live.Bucket(key)
			rows := zoneRecords(bucket).Cursor()
			rowID, raw := rows.First()
			resumed := after != nil && after.Collection == zone.Collection && after.Location == zone.Location && !after.EndOfZone
			if resumed {
				rowID, raw = rows.Seek([]byte(after.RecordID))
				if !bytes.Equal(rowID, []byte(after.RecordID)) || raw == nil {
					return ErrReadChanged
				}
				rowID, raw = rows.Next()
			}
			snapshot := Snapshot{Zone: zone, Seq: sequence(bucket), Records: []Record{}}
			metadata, err := json.Marshal(snapshot)
			if err != nil {
				return err
			}
			overhead := len(metadata) + 1
			for ; rowID != nil; rowID, raw = rows.Next() {
				if err := ctx.Err(); err != nil {
					return err
				}
				if raw == nil {
					return fmt.Errorf("invalid record bucket")
				}
				if len(raw) > MaxInventoryRPCBytes {
					return ErrInventoryItemTooLarge
				}
				var record Record
				cost := len(raw) + 1
				projectMetrics := request.MetricsOnly && bytes.Contains(raw, []byte(`"Payload":`))
				if projectMetrics {
					var metrics RecordMetrics
					if err = unmarshalRecordMetrics(raw, &metrics); err != nil {
						return err
					}
					record = Record{Collection: zone.Collection, Location: zone.Location, ID: metrics.ID, Metrics: metrics.Metrics, Deleted: metrics.Deleted}
					projected, err := json.Marshal(record)
					if err != nil {
						return err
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
					return stop()
				}
				if !projectMetrics {
					if err = json.Unmarshal(raw, &record); err != nil {
						return err
					}
				}
				snapshot.Records = append(snapshot.Records, record)
				used += cost
				last = &InventoryCursor{Collection: zone.Collection, Location: zone.Location, RecordID: string(rowID), Watermark: page.Watermark}
			}
			if len(snapshot.Records) > 0 {
				out = append(out, snapshot)
			} else if !resumed {
				if used+overhead > limit && last != nil {
					return stop()
				}
				out = append(out, snapshot)
				used += overhead
				last = &InventoryCursor{Collection: zone.Collection, Location: zone.Location, Watermark: page.Watermark, EndOfZone: true}
			}
		}
		page.Done = true
		return nil
	})
	if err != nil {
		return nil, InventoryPage{}, err
	}
	return out, page, nil
}
