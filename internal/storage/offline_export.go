package storage

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

// ExportOfflineRecords hands every canonical record of a stopped database or a
// consistent backup to visit, in key order. The file is opened read-only.
// Authority, keys and request receipts do not cross clusters. The current
// layout is required; this is not a legacy-format converter. The rows of a
// zonelog store are read from its directory beside the file.
func ExportOfflineRecords(path string, visit func(Record) error) error {
	db, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return err
	}
	defer db.Close()
	var engine string
	err = db.View(func(tx *bolt.Tx) error {
		meta, live := tx.Bucket(metaBucket), tx.Bucket(liveBucket)
		if meta == nil || live == nil || !bytes.Equal(meta.Get(storageFormatKey), storageFormat) {
			return fmt.Errorf("export requires current storage format")
		}
		if engine = string(meta.Get(engineKey)); engine == string(engineZonelog) {
			return nil
		}
		return live.ForEach(func(key, value []byte) error {
			if value != nil {
				return fmt.Errorf("invalid live zone entry")
			}
			zone, err := decodeZoneKey(key)
			if err != nil {
				return err
			}
			return zoneRecords(live.Bucket(key)).ForEach(func(id, raw []byte) error {
				var r Record
				if err := json.Unmarshal(raw, &r); err != nil {
					return err
				}
				if r.Collection != zone.Collection || r.Location != zone.Location || r.ID != string(id) {
					return fmt.Errorf("record identity differs from its storage key")
				}
				return visit(r)
			})
		})
	})
	if err != nil || engine != string(engineZonelog) {
		return err
	}
	rows, err := openZonelogRows(RecordsDir(path), true)
	if err != nil {
		return err
	}
	defer rows.close()
	return rows.walk(nil, nil, nil, "", true, func(_ protocol.ZoneKey, r *row) (bool, error) {
		if r == nil {
			return true, nil
		}
		return true, visit(*r.record)
	})
}
