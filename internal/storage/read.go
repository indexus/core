package storage

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"sort"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

func dataView(tx *bolt.Tx) (*protocol.View, error) {
	var t Topology
	if err := readJSON(tx.Bucket(metaBucket), viewKey, &t); err != nil {
		return nil, err
	}
	return t.View()
}

// snapshot reads a staged zone: its rows are in the staging bucket itself.
func snapshot(b *bolt.Bucket, z protocol.ZoneKey, includeRequests bool) (Snapshot, error) {
	snap := Snapshot{Zone: z, Seq: sequence(b), Records: []Record{}}
	if b == nil {
		return snap, nil
	}
	err := boltZoneRows(b, "", func(r *row) (bool, error) {
		record, err := r.decode()
		snap.Records = append(snap.Records, record)
		return true, err
	})
	if err == nil && includeRequests {
		err = appendRequests(context.Background(), b, &snap)
	}
	return snap, err
}

// liveSnapshot reads a live zone: its sequence and receipts from the zone
// bucket, its rows from records.
func (s *Store) liveSnapshot(ctx context.Context, tx *bolt.Tx, z protocol.ZoneKey, includeRequests bool) (Snapshot, error) {
	rows, err := rowsOf(s.rows, tx, z, true)
	if err != nil {
		return Snapshot{}, err
	}
	return s.snapshotOfRows(ctx, tx, z, rows, includeRequests)
}

func (s *Store) snapshotOfRows(ctx context.Context, tx *bolt.Tx, z protocol.ZoneKey, rows []*row, includeRequests bool) (Snapshot, error) {
	b := tx.Bucket(liveBucket).Bucket(zoneBytes(z))
	snap := Snapshot{Zone: z, Seq: sequence(b), Records: make([]Record, 0, len(rows))}
	for _, r := range rows {
		if err := ctx.Err(); err != nil {
			return snap, err
		}
		record, err := r.decode()
		if err != nil {
			return snap, err
		}
		snap.Records = append(snap.Records, record)
	}
	if b == nil || !includeRequests {
		return snap, nil
	}
	return snap, appendRequests(ctx, b, &snap)
}

func appendRequests(ctx context.Context, b *bolt.Bucket, snap *Snapshot) error {
	ops := zoneOperations(b)
	if ops == nil {
		return nil
	}
	return ops.ForEach(func(_, raw []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		var op RequestReceipt
		if err := json.Unmarshal(raw, &op); err != nil {
			return err
		}
		snap.Requests = append(snap.Requests, op)
		return nil
	})
}
func (snap Snapshot) Seal() (ZoneSeal, error) {
	records := append([]Record(nil), snap.Records...)
	sort.Slice(records, func(i, j int) bool { return records[i].ID < records[j].ID })
	var items int64
	for i, r := range records {
		z, err := recordZone(r)
		if err != nil {
			return ZoneSeal{}, err
		}
		if z != snap.Zone || i > 0 && records[i-1].ID == r.ID {
			return ZoneSeal{}, ErrConflict
		}
		if !r.Deleted {
			items++
		}
	}
	requests := append([]RequestReceipt(nil), snap.Requests...)
	sort.Slice(requests, func(i, j int) bool { return requests[i].RequestID < requests[j].RequestID })
	for i, op := range requests {
		z, err := protocol.NewZoneKey(op.Collection, op.Location)
		if err != nil || z != snap.Zone || op.RequestID == "" || op.Seq == 0 || op.Seq > snap.Seq || op.Digest == ([32]byte{}) {
			return ZoneSeal{}, ErrConflict
		}
		if i > 0 && requests[i-1].RequestID == op.RequestID {
			return ZoneSeal{}, ErrConflict
		}
	}
	raw, err := json.Marshal(struct {
		Records  []Record
		Requests []RequestReceipt
	}{records, requests})
	if err != nil {
		return ZoneSeal{}, err
	}
	return ZoneSeal{Zone: snap.Zone, Seq: snap.Seq, Digest: sha256.Sum256(raw), Items: items, Bytes: int64(len(raw))}, nil
}
func (s *Store) Snapshot(z protocol.ZoneKey) (Snapshot, error) {
	var out Snapshot
	err := s.view(func(tx *bolt.Tx) error {
		var err error
		out, err = s.liveSnapshot(context.Background(), tx, z, true)
		return err
	})
	return out, err
}
func (s *Store) Inventory(includeRequests bool) ([]Snapshot, error) {
	return s.InventoryContext(context.Background(), includeRequests)
}
func (s *Store) InventoryContext(ctx context.Context, includeRequests bool) ([]Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []Snapshot
	err := s.view(func(tx *bolt.Tx) error {
		var err error
		out, err = s.inventoryScanContext(ctx, tx, includeRequests, nil, 0, nil)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// InventoryRegion lists the writable zones inside region only. A handoff
// re-reads its region several times while it chases live writes; decoding the
// rest of the disk on every pass made that cost proportional to the whole
// holder instead of the moving part.
func (s *Store) InventoryRegion(region causal.Region, includeRequests bool) ([]Snapshot, error) {
	var out []Snapshot
	err := s.view(func(tx *bolt.Tx) error {
		var err error
		out, err = s.inventoryScan(tx, includeRequests, nil, 0, func(id protocol.ID) bool { return region.Contains(id) })
		return err
	})
	return out, err
}

func (s *Store) inventory(includeRequests bool, query *protocol.ZoneKey, generation uint64) ([]Snapshot, error) {
	var out []Snapshot
	err := s.view(func(tx *bolt.Tx) error {
		var err error
		out, err = s.inventoryTx(tx, includeRequests, query, generation)
		return err
	})
	return out, err
}

func (s *Store) inventoryTx(tx *bolt.Tx, includeRequests bool, query *protocol.ZoneKey, generation uint64) ([]Snapshot, error) {
	return s.inventoryScan(tx, includeRequests, query, generation, nil)
}

func (s *Store) inventoryScan(tx *bolt.Tx, includeRequests bool, query *protocol.ZoneKey, generation uint64, within func(protocol.ID) bool) ([]Snapshot, error) {
	return s.inventoryScanContext(context.Background(), tx, includeRequests, query, generation, within)
}
func (s *Store) inventoryScanContext(ctx context.Context, tx *bolt.Tx, includeRequests bool, query *protocol.ZoneKey, generation uint64, within func(protocol.ID) bool) ([]Snapshot, error) {
	var out []Snapshot
	err := s.eachInventoryZoneContext(ctx, tx, query, generation, within, rowsWithPayloads, func(z protocol.ZoneKey, _ *bolt.Bucket, rows []*row) error {
		snap, err := s.snapshotOfRows(ctx, tx, z, rows, includeRequests)
		if err != nil {
			return err
		}
		out = append(out, snap)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// What a walk over zones reads of their rows.
const (
	rowsNone = iota
	rowsMeta
	rowsWithPayloads
)

// eachInventoryZone centralizes selection of writable canonical zones. Derived
// planning metadata and full inventories use the same transaction-local gate.
// visit gets the zone bucket (nil when the zone has rows and nothing else)
// and, unless want is rowsNone, the zone's rows.
func (s *Store) eachInventoryZone(tx *bolt.Tx, query *protocol.ZoneKey, generation uint64, within func(protocol.ID) bool, want int, visit func(protocol.ZoneKey, *bolt.Bucket, []*row) error) error {
	return s.eachInventoryZoneContext(context.Background(), tx, query, generation, within, want, visit)
}

func (s *Store) eachInventoryZoneContext(ctx context.Context, tx *bolt.Tx, query *protocol.ZoneKey, generation uint64, within func(protocol.ID) bool, want int, visit func(protocol.ZoneKey, *bolt.Bucket, []*row) error) error {
	v, err := dataView(tx)
	if err != nil {
		return err
	}
	if generation != 0 && generation != v.Generation {
		return ErrNotOwner
	}
	control, err := s.causalSnapshot(tx)
	if err != nil {
		return err
	}
	keep := func(z protocol.ZoneKey) (bool, error) {
		if within != nil && !within(z.ID) {
			return false, nil
		}
		if err := s.writableIn(control, z); err != nil {
			if errors.Is(err, ErrNotOwner) || errors.Is(err, ErrFrozen) || errors.Is(err, ErrNotReady) {
				return false, nil
			}
			return false, err
		}
		return true, nil
	}
	return s.eachZone(ctx, tx, query, want, keep, visit)
}

// eachZone walks the zones inside query with their rows, one zone at a time.
func (s *Store) eachZone(ctx context.Context, tx *bolt.Tx, query *protocol.ZoneKey, want int, keep func(protocol.ZoneKey) (bool, error), visit func(protocol.ZoneKey, *bolt.Bucket, []*row) error) error {
	live := tx.Bucket(liveBucket)
	var current *protocol.ZoneKey
	var rows []*row
	flush := func() error {
		if current == nil {
			return nil
		}
		z, zoneRows := *current, rows
		current, rows = nil, nil
		return visit(z, live.Bucket(zoneBytes(z)), zoneRows)
	}
	err := s.rows.walk(tx, query, nil, "", want == rowsWithPayloads, func(z protocol.ZoneKey, r *row) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if r != nil {
			rows = append(rows, r)
			return true, nil
		}
		if err := flush(); err != nil {
			return false, err
		}
		ok, err := keep(z)
		if err != nil {
			return false, err
		}
		if !ok {
			return true, errSkipZone
		}
		current = &z
		if want == rowsNone {
			if err := flush(); err != nil {
				return false, err
			}
			return true, errSkipZone
		}
		return true, nil
	})
	if err == nil {
		err = flush()
	}
	if err != nil {
		return err
	}
	return ctx.Err()
}
