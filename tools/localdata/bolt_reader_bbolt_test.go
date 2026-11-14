package main

// Differential test against go.etcd.io/bbolt itself. It goes with bbolt
// when bbolt leaves the module; TestFixture keeps the recorded file.

import (
	"bytes"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	bolt "go.etcd.io/bbolt"
)

var updateBoltFixture = flag.Bool("update-bolt-fixture", false, "rewrite testdata/bolt-v1.db and bolt-v1.dump with bbolt")

func boltFill(tx *bolt.Tx, seed int64, scale int) error {
	rng := rand.New(rand.NewSource(seed))
	value := func(n int) []byte {
		v := make([]byte, n)
		rng.Read(v)
		return v
	}
	boltMeta, err := tx.CreateBucket([]byte("meta"))
	if err != nil {
		return err
	}
	boltMeta.Put([]byte("format"), []byte("IXS1"))
	boltMeta.Put([]byte("empty"), []byte{})
	boltMeta.Put([]byte("big"), value(3000*scale)) // overflow pages
	live, err := tx.CreateBucket([]byte("live"))
	if err != nil {
		return err
	}
	for z := 0; z < 6*scale; z++ {
		zone, err := live.CreateBucket([]byte(fmt.Sprintf("zone%03d", z)))
		if err != nil {
			return err
		}
		n := []int{0, 1, 3, 40, 200, 7}[z%6] // empty, inline and multi-page buckets
		for i := 0; i < n; i++ {
			zone.Put([]byte(fmt.Sprintf("r%05d", i*3)), value(rng.Intn(120)))
		}
		if z%3 == 1 {
			deep, _ := zone.CreateBucket([]byte("deep"))
			deep.Put([]byte("k"), value(10))
			deeper, _ := deep.CreateBucket([]byte("deeper"))
			deeper.Put([]byte("x"), value(2500))
		}
	}
	flat, err := tx.CreateBucket([]byte("ops"))
	if err != nil {
		return err
	}
	for i := 0; i < 500*scale; i++ {
		flat.Put([]byte(fmt.Sprintf("%08d", i*7%1000003)), value(rng.Intn(40)))
	}
	for i := 0; i < 500*scale; i += 3 {
		flat.Delete([]byte(fmt.Sprintf("%08d", i*7%1000003)))
	}
	_, err = tx.CreateBucket([]byte("void"))
	return err
}

func writeBoltFixture(t testing.TB, path string, pageSize int, scale int) {
	db, err := bolt.Open(path, 0o600, &bolt.Options{PageSize: pageSize})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *bolt.Tx) error { return boltFill(tx, 1, scale) }); err != nil {
		t.Fatal(err)
	}
	// A second transaction: the meta with the higher txid must win.
	if err := db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("meta")).Put([]byte("second"), []byte("tx"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func bboltDump(t testing.TB, path string) string {
	db, err := bolt.Open(path, 0o600, &bolt.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var out bytes.Buffer
	var walk func(prefix string, b *bolt.Bucket)
	walk = func(prefix string, b *bolt.Bucket) {
		b.ForEach(func(k, v []byte) error {
			if v == nil {
				fmt.Fprintf(&out, "%s%x/\n", prefix, k)
				walk(fmt.Sprintf("%s%x/", prefix, k), b.Bucket(k))
				return nil
			}
			fmt.Fprintf(&out, "%s%x = %d %x\n", prefix, k, len(v), boltSha6(v))
			return nil
		})
	}
	db.View(func(tx *bolt.Tx) error {
		tx.ForEach(func(name []byte, b *bolt.Bucket) error {
			fmt.Fprintf(&out, "%x/\n", name)
			walk(fmt.Sprintf("%x/", name), b)
			return nil
		})
		return nil
	})
	return out.String()
}

func TestBoltReaderAgainstBbolt(t *testing.T) {
	for _, pageSize := range []int{1024, 4096, 16384} {
		for _, scale := range []int{1, 4} {
			path := filepath.Join(t.TempDir(), "x.db")
			writeBoltFixture(t, path, pageSize, scale)
			db, err := openBolt(path)
			if err != nil {
				t.Fatal(err)
			}
			got, want := boltReaderDump(t, db), bboltDump(t, path)
			db.Close()
			if got != want {
				t.Fatalf("page %d scale %d: dump differs from bbolt", pageSize, scale)
			}
		}
	}
}

func TestWriteBoltReaderFixture(t *testing.T) {
	if !*updateBoltFixture {
		t.Skip("-update-bolt-fixture rewrites testdata/bolt-v1.db")
	}
	path := filepath.Join("testdata", "bolt-v1.db")
	os.Remove(path)
	writeBoltFixture(t, path, 1024, 1)
	// bbolt grows the file ahead of its high-water page; drop that tail.
	db, err := openBolt(path)
	if err != nil {
		t.Fatal(err)
	}
	end := int64(db.highWater) * db.pageSize
	db.Close()
	if err := os.Truncate(path, end); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join("testdata", "bolt-v1.dump"), []byte(bboltDump(t, path)), 0o644); err != nil {
		t.Fatal(err)
	}
}
