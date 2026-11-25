package storage

import (
	"encoding/json"
	"github.com/indexus/go-indexus-core/internal/tree"

	"github.com/indexus/go-indexus-core/internal/causal"
)

// The only storage layout: namespaced values in one bucket per zone.
var storageFormatKey = []byte("storage-format")

// Successor forwarding must survive receipt compaction from the first cession.
// Older layouts may have forgotten those routes; refuse them without migration.
var storageFormat = []byte("indexus-flat-3")

const (
	recordPrefix  byte = 1
	receiptPrefix byte = 2
)

// zoneTable is the path of a zone's bucket: live/<zone>, or
// staging/<operation>/<zone> for a staged copy. Its rows are the zone's
// sequence, its receipts (receiptPrefix) and, staged, its records
// (recordPrefix).
type zoneTable string

func liveZone(z tree.ZoneKey) zoneTable { return zoneTable(key(liveBucket, zoneBytes(z))) }

func (t zoneTable) row(name []byte) string { return string(t) + element(name) }

func (t zoneTable) entry(prefix byte, k []byte) string { return t.row(append([]byte{prefix}, k...)) }

func (t zoneTable) seq(tx *Tx) uint64 { return tx.number8(t.row(sequenceKey)) }

func (t zoneTable) get(tx *Tx, prefix byte, k []byte) []byte { return tx.value(t.entry(prefix, k)) }

// put writes the row k of table prefix and, with used, charges it there.
func (t zoneTable) put(tx *Tx, prefix byte, k, v []byte, used *int64) error {
	name := append([]byte{prefix}, k...)
	if used == nil {
		return tx.put(t.row(name), v)
	}
	return tx.putCounted(t.row(name), name, v, used)
}

func (t zoneTable) putJSON(tx *Tx, prefix byte, k []byte, v any) error {
	raw, err := json.Marshal(v)
	if err == nil {
		err = t.put(tx, prefix, k, raw, nil)
	}
	return err
}

// each visits the rows of table prefix after the key after ("": all), in
// order, with their keys.
func (t zoneTable) each(tx *Tx, prefix byte, after string, visit func(k, v []byte) error) error {
	from := ""
	if after != "" {
		from = t.entry(prefix, []byte(after)) + "\x00"
	}
	var failed error
	err := tx.each(string(t)+string([]byte{prefix}), from, func(path string, v []byte) bool {
		failed = visit(unescape(path[len(t):])[1:], v)
		return failed == nil
	})
	if err != nil {
		return err
	}
	return failed
}

// retiredZonesBucket held the warm discovery journal of builds before
// XFER-KEYS-1. Only refuseRetiredShapes still names it.
var retiredZonesBucket = []byte("causal-migration-zones")

// refuseRetiredShapes refuses a disk whose control state has a shape no
// reader of this build understands, instead of reading it wrong:
//   - a control document without its version key (before REM-87),
//   - one with its knowledge inline, without the Knowledge digest (before E5b),
//   - a transfer holding its zone states in the document ("Zones", before
//     XFER-KEYS-1), or rows of the old discovery journal.
//
// A store this build wrote has none of them. A store without a control
// document (not initialised yet) has nothing to check.
func refuseRetiredShapes(tx *Tx) error {
	raw := tx.value(meta(causalKey))
	if raw == nil {
		return nil
	}
	var doc struct {
		Knowledge causal.Digest
		Transfers map[string]struct {
			Zones json.RawMessage
		}
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return err
	}
	retired := tx.value(meta(controlVersionKey)) == nil || doc.Knowledge == (causal.Digest{}) || tx.any(key(retiredZonesBucket))
	for _, t := range doc.Transfers {
		retired = retired || len(t.Zones) > 0
	}
	if retired {
		return ErrUnsupportedFormat
	}
	return nil
}
