package storage

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

// RecordMetrics is a derived projection, never a transferable user record.
// In particular, Payload and request receipts are deliberately not decoded.
type RecordMetrics struct {
	ID      string
	Metrics []float64
	Deleted bool
}

// Record is canonically marshalled with Payload last. Project only its header:
// json.Unmarshal into a smaller struct still validates (and faults in) the
// entire opaque payload. Writes validate it; content reads verify its body.
func unmarshalRecordMetrics(raw []byte, row *RecordMetrics) error {
	if cut := bytes.Index(raw, []byte(`,"Payload":`)); cut >= 0 && raw[len(raw)-1] == '}' {
		header := make([]byte, cut+1)
		copy(header, raw[:cut])
		header[cut] = '}'
		return json.Unmarshal(header, row)
	}
	return json.Unmarshal(raw, row)
}

type ZoneMetrics struct {
	Zone    protocol.ZoneKey
	Seq     uint64
	Records []RecordMetrics
}

// WalkInventoryMetricsContext visits writable zones from one read transaction,
// with records in canonical ID order. At most one zone's metrics are retained
// by the walker. The visitor must not call Store methods or retain Bolt memory;
// it may accumulate its own compact, derived totals. A returned error means the
// caller must discard those totals, including on cancellation or a corrupt header.
// This is the plain inventory gate: frozen/uninstalled zones are skipped,
// exactly as InventoryContext, rather than claiming a complete causal read.
func (s *Store) WalkInventoryMetricsContext(ctx context.Context, visit func(ZoneMetrics) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.db.View(func(tx *bolt.Tx) error {
		err := s.eachInventoryZoneContext(ctx, tx, nil, 0, nil, func(z protocol.ZoneKey, zone *bolt.Bucket) error {
			result := ZoneMetrics{Zone: z, Seq: sequence(zone)}
			if err := zoneRecords(zone).ForEach(func(_, raw []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				var row RecordMetrics
				if err := unmarshalRecordMetrics(raw, &row); err != nil {
					return err
				}
				result.Records = append(result.Records, row)
				return nil
			}); err != nil {
				return err
			}
			return visit(result)
		})
		if err != nil {
			return err
		}
		return ctx.Err()
	})
}

func (s *Store) ZoneMetricsContext(ctx context.Context, z protocol.ZoneKey) (result ZoneMetrics, err error) {
	result.Zone = z
	err = s.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(liveBucket).Bucket(zoneBytes(z))
		if bucket == nil {
			return ErrReadChanged
		}
		result.Seq = sequence(bucket)
		return zoneRecords(bucket).ForEach(func(_, raw []byte) error {
			if e := ctx.Err(); e != nil {
				return e
			}
			var row RecordMetrics
			if e := unmarshalRecordMetrics(raw, &row); e != nil {
				return e
			}
			result.Records = append(result.Records, row)
			return nil
		})
	})
	return
}
