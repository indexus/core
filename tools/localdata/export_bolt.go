package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/indexus/go-indexus-core/internal/storage"
	bolt "go.etcd.io/bbolt"
)

// exportOffline reads the records of a stopped node: from its bbolt file
// when they are still in it (a node from before zonelog), else from its
// records directory.
func exportOffline(path string, visit func(storage.Record) error) error {
	if inFile, err := exportBolt(path, visit); err != nil || inFile {
		return err
	}
	return storage.ExportOfflineRecords(path, visit)
}

// exportBolt reads the records of a bbolt file written before zonelog, the
// only reader of that layout: buckets meta (storage-format indexus-flat-1,
// no records-engine mark) and live/<collection NUL location>, whose keys
// 0x01 id hold the records' JSON. A file with the mark, or none, holds no
// record (inFile false).
func exportBolt(path string, visit func(storage.Record) error) (inFile bool, err error) {
	if _, err := os.Stat(path); os.IsNotExist(err) {
		return false, nil
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return false, err
	}
	defer db.Close()
	err = db.View(func(tx *bolt.Tx) error {
		meta, live := tx.Bucket([]byte("meta")), tx.Bucket([]byte("live"))
		if meta == nil || live == nil || !bytes.Equal(meta.Get([]byte("storage-format")), []byte("indexus-flat-1")) {
			return fmt.Errorf("export requires current storage format")
		}
		if inFile = meta.Get([]byte("records-engine")) == nil; !inFile {
			return nil
		}
		return live.ForEach(func(key, value []byte) error {
			collection, location, ok := bytes.Cut(key, []byte{0})
			if value != nil || !ok {
				return fmt.Errorf("invalid live zone entry")
			}
			return live.Bucket(key).ForEach(func(k, raw []byte) error {
				if len(k) == 0 || k[0] != 1 || raw == nil {
					return nil
				}
				var r storage.Record
				if err := json.Unmarshal(raw, &r); err != nil {
					return err
				}
				if r.Collection != string(collection) || r.Location != string(location) || r.ID != string(k[1:]) {
					return fmt.Errorf("record identity differs from its storage key")
				}
				return visit(r)
			})
		})
	})
	return inFile, err
}
