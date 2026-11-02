package indexus

import (
	"os"
	"strconv"
)

// zoneKeyID is id(z) = location || collection. Ownership of that id is
// topology.View.Owner / Owner, never a capacity exception (D1).
func zoneKeyID(collection, location string) ([]byte, error) {
	id, err := ZoneID(collection, location)
	if err != nil {
		return nil, err
	}
	return id.Bytes(), nil
}

// DefaultDelegationSize is the default soft item count before a location
// range is owned / may split (-delegation). Override via flag or
// INDEXUS_DELEGATION.
const DefaultDelegationSize = 5_000

func DelegationSize() int {
	if raw := os.Getenv("INDEXUS_DELEGATION"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			return n
		}
	}
	return DefaultDelegationSize
}
