package cluster

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/indexus/go-indexus-core/internal/protocol"
	"sort"

	bolt "go.etcd.io/bbolt"
)

// Reconcile applies only quorum-observed decisions supplied by the authority
// client. Fence resolution and received data activation share one disk commit.
func (s *DataStore) Reconcile(state *State) error {
	if state == nil || state.Cluster != s.cluster {
		return ErrWrongCluster
	}
	var causalMode bool
	if err := s.db.View(func(tx *bolt.Tx) error { causalMode = tx.Bucket(metaBucket).Get(causalKey) != nil; return nil }); err != nil {
		return err
	}
	if causalMode {
		return fmt.Errorf("quorum reconcile refused on causal store")
	}
	latest, err := state.Topology.View()
	if err != nil {
		return err
	}
	// A repeated quorum observation is usually a read-only operation. Do not
	// fsync or rescan every data byte merely to observe the same decision.
	needed := true
	err = s.db.View(func(tx *bolt.Tx) error {
		meta := tx.Bucket(metaBucket)
		if bound := state.StorageIDs[s.node]; bound != "" && bound != string(meta.Get([]byte("storage-id"))) {
			return ErrMissingData
		}
		if meta.Get(viewKey) == nil {
			return nil
		}
		current, err := dataView(tx)
		if err != nil {
			return err
		}
		if current.Digest != latest.Digest || current.Generation != latest.Generation {
			return nil
		}
		if raw := meta.Get(fenceKey); raw != nil {
			var f durableFence
			if err := json.Unmarshal(raw, &f); err != nil {
				return err
			}
			intent := state.Transactions[f.Transaction]
			if intent == nil || intent.Status != "preparing" {
				return nil
			}
		}
		for id, intent := range state.Transactions {
			if intent.Status != "preparing" && pendingDecision(tx, id) == nil {
				return nil
			}
			if intent.Status == "aborted" && tx.Bucket(stagingBucket).Bucket([]byte(id)) != nil {
				return nil
			}
		}
		needed = false
		return nil
	})
	if err != nil || !needed {
		return err
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		meta := tx.Bucket(metaBucket)
		if bound := state.StorageIDs[s.node]; bound != "" && bound != string(meta.Get([]byte("storage-id"))) {
			return ErrMissingData
		}
		if meta.Get(viewKey) == nil {
			if latest.Generation > 1 && latest.HasName(s.node) {
				return ErrMissingData
			}
			return putJSON(meta, viewKey, state.Topology)
		}
		current, err := dataView(tx)
		if err != nil {
			return err
		}
		if current.Generation > latest.Generation {
			return ErrConflict
		}
		var committed []*Transaction
		for _, intent := range state.Transactions {
			if intent.Status == "committed" && intent.Result.Generation > current.Generation && intent.Result.Generation <= latest.Generation {
				committed = append(committed, intent)
			}
		}
		sort.Slice(committed, func(i, j int) bool { return committed[i].Result.Generation < committed[j].Result.Generation })
		for _, intent := range committed {
			if current.Digest != intent.Base.Digest {
				return ErrConflict
			}
			next, err := intent.Result.View()
			if err != nil {
				return err
			}
			if current.HasName(s.node) {
				var fence durableFence
				if err := readJSON(meta, fenceKey, &fence); err != nil {
					return fmt.Errorf("activation without durable source fence: %w", err)
				}
				if fence.Transaction != intent.ID || fence.BaseDigest != current.Digest {
					return ErrConflict
				}
			}
			if err := s.activate(tx, intent, current, next); err != nil {
				return err
			}
			if err := putJSON(meta, viewKey, intent.Result); err != nil {
				return err
			}
			if err := meta.Delete(fenceKey); err != nil {
				return err
			}
			current = next
		}
		if current.Digest != latest.Digest {
			return ErrConflict
		}
		if raw := meta.Get(fenceKey); raw != nil {
			var f durableFence
			if err := json.Unmarshal(raw, &f); err != nil {
				return err
			}
			intent := state.Transactions[f.Transaction]
			if intent == nil {
				return ErrConflict
			}
			if intent.Status == "aborted" {
				if f.BaseDigest != current.Digest {
					return ErrConflict
				}
				if err := meta.Delete(fenceKey); err != nil {
					return err
				}
			}
		}
		// An aborted transfer is never activated. Its reserved physical bytes are
		// reclaimed only after the authoritative abort has been observed.
		for id, intent := range state.Transactions {
			if intent.Status == "aborted" && tx.Bucket(stagingBucket).Bucket([]byte(id)) != nil {
				if err := tx.Bucket(stagingBucket).DeleteBucket([]byte(id)); err != nil {
					return err
				}
			}
		}
		decisions, err := meta.CreateBucketIfNotExists(decisionsBucket)
		if err != nil {
			return err
		}
		for id, intent := range state.Transactions {
			if intent.Status == "preparing" {
				continue
			}
			if err := decisions.Put([]byte(id), []byte(intent.Status)); err != nil {
				return err
			}
		}

		return s.checkCapacity(tx)
	})
}
func (s *DataStore) activate(tx *bolt.Tx, intent *Transaction, old, next *protocol.View) error {
	live := tx.Bucket(liveBucket)
	// If an old residual zone comes back to this node, its obsolete contents
	// must not reappear. The old authoritative owner's complete inventory wins.
	var stale [][]byte
	if err := live.ForEach(func(k, _ []byte) error {
		parts := bytes.SplitN(k, []byte{0}, 2)
		if len(parts) != 2 {
			return ErrConflict
		}
		z, err := protocol.NewZoneKey(string(parts[0]), string(parts[1]))
		if err != nil {
			return err
		}
		if old.NameOf(old.Owner(z.ID)) != s.node && next.NameOf(next.Owner(z.ID)) == s.node {
			stale = append(stale, bytes.Clone(k))
		}
		return nil
	}); err != nil {
		return err
	}
	for _, key := range stale {
		if err := live.DeleteBucket(key); err != nil {
			return err
		}
	}
	if err := s.installReceipts(tx, intent.ID, intent.Receipts); err != nil {
		return err
	}

	// GC is coupled to both the committed decision and a matching durable
	// receiver certificate. No pressure-based or timeout shortcut exists here.
	if fence, ok := intent.Fences[s.node]; ok {
		for _, seal := range fence.Zones {
			if next.NameOf(next.Owner(seal.Zone.ID)) == s.node {
				continue
			}
			receipt, ok := intent.Receipts[sealKey(seal.Zone)]
			if !ok || receipt.Source != s.node || receipt.Seal != seal {
				return ErrNotReady
			}
			key := zoneBytes(seal.Zone)
			if live.Bucket(key) != nil {
				if err := live.DeleteBucket(key); err != nil {
					return err
				}
			}
			history := tx.Bucket(historyBucket)
			if history.Bucket(key) != nil {
				if err := history.DeleteBucket(key); err != nil {
					return err
				}
			}
		}
	}
	stages := tx.Bucket(stagingBucket)
	if stages.Bucket([]byte(intent.ID)) != nil {
		return stages.DeleteBucket([]byte(intent.ID))
	}
	return nil
}

func (s *DataStore) Freeze(transaction string, base [32]byte) (Fence, error) {
	result := Fence{Node: s.node, BaseDigest: base}
	if transaction == "" {
		return result, ErrConflict
	}
	err := s.db.Update(func(tx *bolt.Tx) error {
		if err := pendingDecision(tx, transaction); err != nil {
			return err
		}
		v, err := dataView(tx)
		if err != nil {
			return err
		}
		if v.Digest != base {
			return ErrConflict
		}
		meta := tx.Bucket(metaBucket)
		f := durableFence{transaction, base}
		if raw := meta.Get(fenceKey); raw != nil {
			var old durableFence
			if err := json.Unmarshal(raw, &old); err != nil {
				return err
			}
			if old != f {
				return ErrConflict
			}
		}
		if err := putJSON(meta, fenceKey, f); err != nil {
			return err
		}
		return tx.Bucket(liveBucket).ForEach(func(k, value []byte) error {
			parts := bytes.SplitN(k, []byte{0}, 2)
			if value != nil || len(parts) != 2 {
				return fmt.Errorf("invalid zone bucket")
			}
			z, err := protocol.NewZoneKey(string(parts[0]), string(parts[1]))
			if err != nil {
				return err
			}
			if v.NameOf(v.Owner(z.ID)) != s.node {
				return nil
			}
			snap, err := snapshot(tx.Bucket(liveBucket).Bucket(k), z, true)
			if err != nil {
				return err
			}
			seal, err := snap.Seal()
			if err != nil {
				return err
			}
			result.Zones = append(result.Zones, seal)
			return nil
		})
	})
	return result, err
}

func (s *DataStore) Topology() (Topology, error) {
	var out Topology
	err := s.db.View(func(tx *bolt.Tx) error { return readJSON(tx.Bucket(metaBucket), viewKey, &out) })
	return out, err
}

func (s *DataStore) Frozen() (string, error) {
	var id string
	err := s.db.View(func(tx *bolt.Tx) error {
		if raw := tx.Bucket(metaBucket).Get(fenceKey); raw != nil {
			var fence durableFence
			if err := json.Unmarshal(raw, &fence); err != nil {
				return err
			}
			id = fence.Transaction
		}
		return nil
	})
	return id, err
}

func (s *DataStore) Progress(transaction string, z protocol.ZoneKey) (uint64, error) {
	var seq uint64
	err := s.db.View(func(tx *bolt.Tx) error {
		b, err := stagedZone(tx, transaction, z)
		if err != nil {
			return err
		}
		seq = sequence(b)
		return nil
	})
	return seq, err
}

func (s *DataStore) Scan(zone protocol.ZoneKey, generation uint64) ([]DataSnapshot, error) {
	return s.inventory(false, &zone, generation)
}

type durableFence struct {
	Transaction string
	BaseDigest  [32]byte
}
