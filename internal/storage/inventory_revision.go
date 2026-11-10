package storage

import (
	"encoding/binary"
	"fmt"
	bolt "go.etcd.io/bbolt"
	"math"
)

var inventoryEpochKey = []byte("inventory-rewrite-epoch")

// A rewritten Bolt file restarts its physical transaction IDs. Offset them so
// old paginated cursors cannot become valid again after later client writes.
func inventoryWatermark(tx *bolt.Tx) (uint64, error) {
	var base uint64
	if raw := tx.Bucket(metaBucket).Get(inventoryEpochKey); raw != nil {
		if len(raw) != 8 {
			return 0, fmt.Errorf("invalid inventory rewrite epoch")
		}
		base = binary.BigEndian.Uint64(raw)
	}
	id := uint64(tx.ID())
	if base > math.MaxUint64-id {
		return 0, fmt.Errorf("inventory watermark overflow")
	}
	return base + id, nil
}
