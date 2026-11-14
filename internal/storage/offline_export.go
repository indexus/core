package storage

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/indexus/go-indexus-core/internal/zonelog"
	"os"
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
	if _, err := os.Stat(path); err == nil {
		if inFile, err := exportBolt(path, visit); err != nil || inFile {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	db, err := zonelog.Open(RecordsDir(path), zonelog.Options{NoSync: true})
	if err != nil {
		return err
	}
	defer db.Close()
	return newTx(db, false).walk(nil, nil, "", true, func(_ protocol.ZoneKey, r *row) (bool, error) {
		if r == nil {
			return true, nil
		}
		return true, visit(*r.record)
	})
}

// exportBolt reads a bbolt file: the records themselves when they are in
// it (a store from before zonelog; inFile), else nothing.
func exportBolt(path string, visit func(Record) error) (inFile bool, err error) {
	db, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return false, err
	}
	defer db.Close()
	err = db.View(func(tx *bolt.Tx) error {
		meta, live := tx.Bucket(metaBucket), tx.Bucket(liveBucket)
		if meta == nil || live == nil || !bytes.Equal(meta.Get(storageFormatKey), storageFormat) {
			return fmt.Errorf("export requires current storage format")
		}
		if inFile = meta.Get(engineKey) == nil; !inFile {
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
			return live.Bucket(key).ForEach(func(k, raw []byte) error {
				if len(k) == 0 || k[0] != recordPrefix || raw == nil {
					return nil
				}
				var r Record
				if err := json.Unmarshal(raw, &r); err != nil {
					return err
				}
				if r.Collection != zone.Collection || r.Location != zone.Location || r.ID != string(k[1:]) {
					return fmt.Errorf("record identity differs from its storage key")
				}
				return visit(r)
			})
		})
	})
	return inFile, err
}
