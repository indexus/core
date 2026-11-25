package storage

import (
	"bytes"
	"encoding/json"
	"slices"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// Read delegations are local forwarding hints, never authority. Emission writes
// one in the same transaction as the irreversible cession. Installation removes
// the acquired region in the same transaction as mounting it. Unlike completed
// operation receipts, these current successors survive authority compaction.
var readDelegationsKey = []byte("read-delegations")

type readDelegation struct {
	Region tree.Region
	Holder causal.Holder
}

func readDelegations(tx *Tx) ([]readDelegation, error) {
	var out []readDelegation
	if raw := tx.value(meta(readDelegationsKey)); len(raw) > 0 {
		if err := json.Unmarshal(raw, &out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// replaceReadDelegation overlays a region, preserving its disjoint remainder.
// A nil holder means this disk has acquired the region. Siblings pointing to
// the same successor are merged: repeated full-region round trips retain no
// per-transfer history. Size follows the current geometric fragmentation.
func replaceReadDelegation(tx *Tx, region tree.Region, holder *causal.Holder) error {
	old, err := readDelegations(tx)
	if err != nil {
		return err
	}
	var next []readDelegation
	for _, d := range old {
		for _, rest := range d.Region.Subtract(region) {
			next = append(next, readDelegation{rest, d.Holder})
		}
	}
	if holder != nil {
		next = append(next, readDelegation{region, *holder})
	}
	merged := map[tree.Region]causal.Holder{}
	for _, d := range next {
		for {
			joined := false
			for i, mask := range d.Region.Mask {
				for bit := byte(128); bit != 0; bit >>= 1 {
					if mask&bit == 0 {
						continue
					}
					sibling := d.Region
					sibling.Value[i] ^= bit
					if h, ok := merged[sibling]; ok && h == d.Holder {
						delete(merged, sibling)
						d.Region.Mask[i] &^= bit
						d.Region.Value[i] &^= bit
						joined = true
						break
					}
				}
				if joined {
					break
				}
			}
			if !joined {
				break
			}
		}
		merged[d.Region] = d.Holder
	}
	next = next[:0]
	for r, h := range merged {
		next = append(next, readDelegation{r, h})
	}
	slices.SortFunc(next, func(a, b readDelegation) int {
		if c := bytes.Compare(a.Region.Value[:], b.Region.Value[:]); c != 0 {
			return c
		}
		return bytes.Compare(a.Region.Mask[:], b.Region.Mask[:])
	})
	if len(next) == 0 {
		return tx.del(meta(readDelegationsKey))
	}
	return tx.putJSON(meta(readDelegationsKey), next)
}
