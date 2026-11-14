package storage

import (
	"os"
	"time"

	bolt "go.etcd.io/bbolt"
)

// migrateBolt moves, once, the control state of a store made while it was
// still a bbolt file beside the zonelog rows: every bucket becomes control
// rows in one batch, then the file is renamed path+".migrated". A file that
// also holds the records (no engine mark) is refused: export it.
func (s *Store) migrateBolt() error {
	if _, err := os.Stat(s.path); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	db, err := bolt.Open(s.path, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return err
	}
	err = db.View(func(old *bolt.Tx) error {
		if meta := old.Bucket(metaBucket); meta != nil && meta.Get(engineKey) == nil && meta.Get(causalKey) != nil {
			return ErrOldEngine
		}
		return s.update(func(tx *Tx) error {
			return old.ForEach(func(name []byte, b *bolt.Bucket) error {
				return copyBolt(tx, b, key(name))
			})
		})
	})
	if cerr := db.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return os.Rename(s.path, s.path+".migrated")
}

// copyBolt copies the bucket from to the rows below path. An empty bucket
// below the top is an empty row: a reservation (staging/<operation>).
func copyBolt(tx *Tx, from *bolt.Bucket, path string) error {
	return from.ForEach(func(k, v []byte) error {
		below := path + element(k)
		if v != nil {
			return tx.put(below, v)
		}
		if first, _ := from.Bucket(k).Cursor().First(); first == nil {
			return tx.put(below, nil)
		}
		return copyBolt(tx, from.Bucket(k), below)
	})
}
