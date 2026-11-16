package storage

import "github.com/indexus/go-indexus-core/internal/zonelog"

// ZoneSum is what the records at or below a zone add up to, as zonelog keeps
// it in its segments: no record is read. Only is the one location holding
// them all, or "".
type ZoneSum = zonelog.Sum

// ZoneChildren is [0] the records placed exactly at a zone and [1+c] those
// at or below its child c. It reads every row the disk holds, whatever its
// authority: zones handed away and not yet collected count until they are.
func (s *Store) ZoneChildren(collection, location string) ([65]ZoneSum, error) {
	return s.db.Children(collection, location)
}

// ZoneTotal is what every record at or below a zone adds up to.
func (s *Store) ZoneTotal(collection, location string) (ZoneSum, error) {
	return s.db.Total(collection, location)
}

// Collections lists the collections this store holds rows of.
func (s *Store) Collections() []string { return s.db.Collections() }
