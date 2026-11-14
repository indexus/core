package storage

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/indexus/go-indexus-core/internal/protocol"
)

// The only storage layout: namespaced values in one bucket per zone.
var storageFormatKey = []byte("storage-format")
var storageFormat = []byte("indexus-flat-1")

const (
	recordPrefix  byte = 1
	receiptPrefix byte = 2
)

// zoneTable is the path of a zone's bucket: live/<zone>, or
// staging/<operation>/<zone> for a staged copy. Its rows are the zone's
// sequence, its receipts (receiptPrefix) and, staged, its records
// (recordPrefix).
type zoneTable string

func liveZone(z protocol.ZoneKey) zoneTable { return zoneTable(key(liveBucket, zoneBytes(z))) }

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

// Stored keys use collection NUL location. Decode in one place, without the
// temporary slice-of-slices produced by SplitN for every inventory zone.
func decodeZoneKey(raw []byte) (protocol.ZoneKey, error) {
	collection, location, ok := bytes.Cut(raw, []byte{0})
	if !ok {
		return protocol.ZoneKey{}, fmt.Errorf("invalid zone key")
	}
	return protocol.NewZoneKey(string(collection), string(location))
}
