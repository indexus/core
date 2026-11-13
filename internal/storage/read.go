package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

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

func snapshot(b *bolt.Bucket, z protocol.ZoneKey, includeRequests bool) (Snapshot, error) {
	return snapshotContext(context.Background(), b, z, includeRequests)
}
func snapshotContext(ctx context.Context, b *bolt.Bucket, z protocol.ZoneKey, includeRequests bool) (Snapshot, error) {
	snap := Snapshot{Zone: z, Seq: sequence(b), Records: []Record{}}
	if b == nil {
		return snap, nil
	}
	err := zoneRecords(b).ForEach(func(_, value []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		var r Record
		if err := json.Unmarshal(value, &r); err != nil {
			return err
		}
		snap.Records = append(snap.Records, r)
		return nil
	})
	if err != nil {
		return snap, err
	}
	if ops := zoneOperations(b); includeRequests && ops != nil {
		err = ops.ForEach(func(_, raw []byte) error {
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
	return snap, err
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
	err := s.db.View(func(tx *bolt.Tx) error {
		var err error
		out, err = snapshot(tx.Bucket(liveBucket).Bucket(zoneBytes(z)), z, true)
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
	err := s.db.View(func(tx *bolt.Tx) error {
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
	err := s.db.View(func(tx *bolt.Tx) error {
		var err error
		out, err = s.inventoryScan(tx, includeRequests, nil, 0, func(id protocol.ID) bool { return region.Contains(id) })
		return err
	})
	return out, err
}

func (s *Store) inventory(includeRequests bool, query *protocol.ZoneKey, generation uint64) ([]Snapshot, error) {
	var out []Snapshot
	err := s.db.View(func(tx *bolt.Tx) error {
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
	err := s.eachInventoryZoneContext(ctx, tx, query, generation, within, func(z protocol.ZoneKey, zone *bolt.Bucket) error {
		snap, err := snapshotContext(ctx, zone, z, includeRequests)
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

// eachInventoryZone centralizes selection of writable canonical zones. Derived
// planning metadata and full inventories use the same transaction-local gate.
func (s *Store) eachInventoryZone(tx *bolt.Tx, query *protocol.ZoneKey, generation uint64, within func(protocol.ID) bool, visit func(protocol.ZoneKey, *bolt.Bucket) error) error {
	return s.eachInventoryZoneContext(context.Background(), tx, query, generation, within, visit)
}
func (s *Store) eachInventoryZoneContext(ctx context.Context, tx *bolt.Tx, query *protocol.ZoneKey, generation uint64, within func(protocol.ID) bool, visit func(protocol.ZoneKey, *bolt.Bucket) error) error {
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
	visitBucket := func(k, value []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if value != nil {
			return fmt.Errorf("invalid live zone bucket")
		}
		z, err := decodeZoneKey(k)
		if err != nil {
			return err
		}
		if query != nil && (query.Collection != z.Collection || (query.Location != "@" && !strings.HasPrefix(z.Location, query.Location))) {
			return nil
		}
		if within != nil && !within(z.ID) {
			return nil
		}
		if err := s.writableIn(control, z); err != nil {
			if errors.Is(err, ErrNotOwner) || errors.Is(err, ErrFrozen) || errors.Is(err, ErrNotReady) {
				return nil
			}
			return err
		}
		return visit(z, tx.Bucket(liveBucket).Bucket(k))
	}
	live := tx.Bucket(liveBucket)
	if query == nil {
		return live.ForEach(visitBucket)
	}
	prefix := []byte(query.Collection + "\x00")
	if query.Location != "@" {
		prefix = append(prefix, query.Location...)
	}
	cursor := live.Cursor()
	for k, value := cursor.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, value = cursor.Next() {
		if err := visitBucket(k, value); err != nil {
			return err
		}
	}
	return ctx.Err()
}
