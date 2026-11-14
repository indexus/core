package storage

import (
	"fmt"

	"github.com/indexus/go-indexus-core/internal/zonelog"
)

// ZoneSum is what the records at or below a zone add up to, as zonelog keeps
// it in its segments: no record is read. Only is the one location holding
// them all, or "".
type ZoneSum struct {
	Count   int64   // records
	Weight  float64 // items: the sum of the records' weights
	Metrics []float64
	Only    string
}

// ZoneSums reports whether this store keeps zone sums (the zonelog engine).
func (s *Store) ZoneSums() bool {
	_, ok := s.rows.(*zonelogRows)
	return ok
}

// ZoneChildren is [0] the records placed exactly at a zone and [1+c] those
// at or below its child c. It reads every row the disk holds, whatever its
// authority: zones handed away and not yet collected count until they are.
func (s *Store) ZoneChildren(collection, location string) ([65]ZoneSum, error) {
	var out [65]ZoneSum
	rows, ok := s.rows.(*zonelogRows)
	if !ok {
		return out, ErrBulkEngine
	}
	sums, err := rows.db.Children(collection, location)
	for i, sum := range sums {
		out[i] = zoneSum(sum)
	}
	return out, err
}

// ZoneTotal is what every record at or below a zone adds up to.
func (s *Store) ZoneTotal(collection, location string) (ZoneSum, error) {
	if location == "@" || location == "" {
		children, err := s.ZoneChildren(collection, "@")
		return totalOf(children), err
	}
	parent := location[:len(location)-1]
	if parent == "" {
		parent = "@"
	}
	children, err := s.ZoneChildren(collection, parent)
	if err != nil {
		return ZoneSum{}, err
	}
	at := alphabetIndex(location[len(location)-1])
	if at < 0 {
		return ZoneSum{}, fmt.Errorf("zone %q: bad character", location)
	}
	return children[1+at], nil
}

func totalOf(children [65]ZoneSum) ZoneSum {
	var out ZoneSum
	parts := 0
	for _, part := range children {
		if part.Count == 0 {
			continue
		}
		parts++
		out.Count += part.Count
		out.Weight += part.Weight
		for len(out.Metrics) < len(part.Metrics) {
			out.Metrics = append(out.Metrics, 0)
		}
		for i, v := range part.Metrics {
			out.Metrics[i] += v
		}
		out.Only = part.Only
	}
	if parts != 1 {
		out.Only = ""
	}
	return out
}

func zoneSum(sum zonelog.Sum) ZoneSum {
	return ZoneSum{Count: sum.Count, Weight: sum.Weight, Metrics: append([]float64(nil), sum.Metrics...), Only: sum.Only}
}

// Collections lists the collections this store holds rows of.
func (s *Store) Collections() []string {
	if rows, ok := s.rows.(*zonelogRows); ok {
		return rows.db.Collections()
	}
	return nil
}

const routingAlphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_"

func alphabetIndex(c byte) int {
	for i := range len(routingAlphabet) {
		if routingAlphabet[i] == c {
			return i
		}
	}
	return -1
}
