package storage

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	bolt "go.etcd.io/bbolt"
)

// ExportOfflineRecords hands every canonical record of a stopped database or a
// consistent backup to visit, in key order. The file is opened read-only.
// Authority, keys and request receipts do not cross clusters. The current
// layout is required; this is not a legacy-format converter.
func ExportOfflineRecords(path string, visit func(Record) error) error {
	db, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return err
	}
	defer db.Close()
	return db.View(func(tx *bolt.Tx) error {
		meta, live := tx.Bucket(metaBucket), tx.Bucket(liveBucket)
		if meta == nil || live == nil || !bytes.Equal(meta.Get(storageFormatKey), storageFormat) {
			return fmt.Errorf("export requires current storage format")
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
}
