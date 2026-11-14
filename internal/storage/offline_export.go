package storage

import (
	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/zonelog"
)

// ExportOfflineRecords hands every canonical record of a stopped store or a
// consistent backup to visit, in key order, from its records directory.
// Authority, keys and request receipts do not cross clusters. The records
// of a node from before zonelog are in its bbolt file: localdata -export
// reads those.
func ExportOfflineRecords(path string, visit func(Record) error) error {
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
