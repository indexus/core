package storage

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash"
	"path/filepath"
	"testing"

	bolt "go.etcd.io/bbolt"
)

// The digests below were computed on the code before data.go was split. They pin
// the exact bytes written to bbolt (buckets, keys, values, in order), so a
// refactor of the write path that changes the disk format fails here.
const (
	diskDigestFull        = "322a513aa66d8b26624154f2a5a0c9b5ad77a8ddb3ce9763a6a72cdec17d7223"
	diskDigestOmitHistory = "9d5b104d440c7a30ed4c3461a5803e29be8d52b0e2ea471de73c0718d058c644"
	diskDigestStaged      = "b2c7a2a8cf2c51442abb5dbfefd364f84fd25dec0670149a6f3b43d1f1b83468"
)

func TestDiskDigestOfFixedMutationSequence(t *testing.T) {
	t.Setenv("INDEXUS_STORAGE_ENGINE", EngineBbolt) // it digests the bbolt file
	dir := t.TempDir()
	full := openTestData(t, filepath.Join(dir, "full.db"), "D")
	defer full.Close()
	fixDigestIdentity(t, full)
	initTestCausal(t, full)
	writeDigestSequence(t, full)

	quiet, err := OpenWithOptions(filepath.Join(dir, "quiet.db"), "D", "test", 1<<24, Options{OmitHistory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer quiet.Close()
	fixDigestIdentity(t, quiet)
	initTestCausal(t, quiet)
	writeDigestSequence(t, quiet)

	staged := openTestData(t, filepath.Join(dir, "staged.db"), "E")
	defer staged.Close()
	fixDigestIdentity(t, staged)
	initTestCausal(t, staged)
	stageDigestSequence(t, full, staged)

	for _, c := range []struct {
		name  string
		store *Store
		want  string
	}{
		{"full", full, diskDigestFull},
		{"omit-history", quiet, diskDigestOmitHistory},
		{"staged", staged, diskDigestStaged},
	} {
		if got := diskDigest(t, c.store); got != c.want {
			t.Errorf("%s disk digest = %s, want %s", c.name, got, c.want)
		}
	}
}

// fixDigestIdentity replaces the random storage identity, which also enters the
// causal genesis, so the whole file is reproducible.
func fixDigestIdentity(t *testing.T, s *Store) {
	t.Helper()
	err := s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(metaBucket).Put([]byte("storage-id"), []byte("00112233445566778899aabbccddeeff"))
	})
	if err != nil {
		t.Fatal(err)
	}
}

func writeDigestSequence(t *testing.T, s *Store) {
	t.Helper()
	write := func(request string, r Record) {
		t.Helper()
		if _, _, _, err := s.ApplyRecord(request, r); err != nil {
			t.Fatalf("%s: %v", request, err)
		}
	}
	payload := json.RawMessage(`{"name":"first","tags":["a","b"]}`)
	write("c1", Record{Collection: "Demo000000000000", Location: "aa", ID: "r1", Metrics: []float64{1.5, -2}, Payload: payload})
	write("c2", Record{Collection: "Demo000000000000", Location: "aa", ID: "r2", Metrics: []float64{3}})
	write("c3", Record{Collection: "Demo000000000000", Location: "ab", ID: "r3"})
	write("c4", Record{Collection: "Other00000000001", Location: "aa", ID: "r1", Metrics: []float64{0.25}})
	// Update, then delete, then recreate under the same ID.
	write("u1", Record{Collection: "Demo000000000000", Location: "aa", ID: "r1", Metrics: []float64{4, 5}})
	write("d1", Record{Collection: "Demo000000000000", Location: "aa", ID: "r2", Deleted: true})
	write("u2", Record{Collection: "Demo000000000000", Location: "aa", ID: "r2", Metrics: []float64{6}})
	// An identical retry is replayed without a new mutation.
	m, _, applied, err := s.ApplyRecord("c3", Record{Collection: "Demo000000000000", Location: "ab", ID: "r3"})
	if err != nil || applied || m.Seq != 1 {
		t.Fatalf("replay = %+v applied=%v err=%v", m, applied, err)
	}
	// A conflicting retry is refused and leaves the disk untouched.
	if _, _, _, err = s.ApplyRecord("c3", Record{Collection: "Demo000000000000", Location: "ab", ID: "r3", Metrics: []float64{9}}); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflicting replay err = %v", err)
	}
	// A cold pin makes every applied write also bump the cold activity counter.
	err = s.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(metaBucket).Put(coldPinKey, []byte(`{}`)) })
	if err != nil {
		t.Fatal(err)
	}
	write("p1", Record{Collection: "Demo000000000000", Location: "ab", ID: "r4", Metrics: []float64{7}})
	err = s.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(metaBucket).Delete(coldPinKey) })
	if err != nil {
		t.Fatal(err)
	}
}

// stageDigestSequence copies one zone of source into target through the
// prepare, mirror and certify path a handoff uses.
func stageDigestSequence(t *testing.T, source, target *Store) {
	t.Helper()
	zone, err := recordZone(Record{Collection: "Demo000000000000", Location: "aa", ID: "r1"})
	if err != nil {
		t.Fatal(err)
	}
	snap, err := source.Snapshot(zone)
	if err != nil {
		t.Fatal(err)
	}
	base := snap
	base.Seq = 2
	base.Records = []Record{{Collection: "Demo000000000000", Location: "aa", ID: "r1", Metrics: []float64{1.5, -2}, Payload: json.RawMessage(`{"name":"first","tags":["a","b"]}`)}, {Collection: "Demo000000000000", Location: "aa", ID: "r2", Metrics: []float64{3}}}
	base.Requests = nil
	for _, r := range snap.Requests {
		if r.Seq <= 2 {
			base.Requests = append(base.Requests, r)
		}
	}
	if _, err = target.Prepare("t1", "D", []Snapshot{base}); err != nil {
		t.Fatal(err)
	}
	backlog, err := source.Mutations(zone, 2, snap.Seq)
	if err != nil {
		t.Fatal(err)
	}
	if err = target.Mirror("t1", zone, backlog); err != nil {
		t.Fatal(err)
	}
	// A retried mirror round is accepted without a second write.
	if err = target.Mirror("t1", zone, backlog); err != nil {
		t.Fatal(err)
	}
	seal, err := snap.Seal()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = target.Certify("t1", "D", seal); err != nil {
		t.Fatal(err)
	}
}

// diskDigest hashes every bucket, key and value in bbolt order.
func diskDigest(t *testing.T, s *Store) string {
	t.Helper()
	h := sha256.New()
	err := s.db.View(func(tx *bolt.Tx) error {
		return tx.ForEach(func(name []byte, b *bolt.Bucket) error {
			digestField(h, 'B', name)
			return digestBucket(h, b)
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func digestBucket(h hash.Hash, b *bolt.Bucket) error {
	err := b.ForEach(func(k, v []byte) error {
		if v == nil {
			digestField(h, 'B', k)
			return digestBucket(h, b.Bucket(k))
		}
		digestField(h, 'K', k)
		digestField(h, 'V', v)
		return nil
	})
	digestField(h, 'E', nil)
	return err
}

func digestField(h hash.Hash, kind byte, raw []byte) {
	var size [9]byte
	size[0] = kind
	binary.BigEndian.PutUint64(size[1:], uint64(len(raw)))
	h.Write(size[:])
	h.Write(raw)
}
