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
	Weight  float64 `json:",omitempty"`
}

// Count is how many items a record stands for.
func (r RecordMetrics) Count() float64 { return WeightOf(r.Weight) }

// WeightOf reads a stored weight: 0 is 1.
func WeightOf(weight float64) float64 {
	if weight == 0 {
		return 1
	}
	return weight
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
	return s.view(func(tx *bolt.Tx) error {
		return s.eachInventoryZoneContext(ctx, tx, nil, 0, nil, rowsMeta, func(z protocol.ZoneKey, zone *bolt.Bucket, rows []*row) error {
			result := ZoneMetrics{Zone: z, Seq: sequence(zone), Records: make([]RecordMetrics, 0, len(rows))}
			for _, r := range rows {
				m, err := r.metrics()
				if err != nil {
					return err
				}
				result.Records = append(result.Records, m)
			}
			return visit(result)
		})
	})
}

func (s *Store) ZoneMetricsContext(ctx context.Context, z protocol.ZoneKey) (result ZoneMetrics, err error) {
	result.Zone = z
	err = s.view(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(liveBucket).Bucket(zoneBytes(z))
		result.Seq = sequence(bucket)
		err := s.rows.zone(tx, z, "", false, func(r *row) (bool, error) {
			if e := ctx.Err(); e != nil {
				return false, e
			}
			m, e := r.metrics()
			result.Records = append(result.Records, m)
			return e == nil, e
		})
		if err == nil && bucket == nil && len(result.Records) == 0 {
			err = ErrReadChanged
		}
		return err
	})
	return
}
