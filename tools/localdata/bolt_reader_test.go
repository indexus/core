package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// dump lists every key of db, nested buckets included, in ForEach order,
// and checks that Get and Bucket agree with ForEach.
func boltReaderDump(t testing.TB, db *boltDB) string {
	var out strings.Builder
	var walk func(prefix string, b *boltBucket)
	walk = func(prefix string, b *boltBucket) {
		err := b.ForEach(func(k, v []byte) error {
			if v == nil {
				fmt.Fprintf(&out, "%s%x/\n", prefix, k)
				sub, err := b.Bucket(k)
				if err != nil || sub == nil {
					return fmt.Errorf("Bucket(%x) = %v, %v", k, sub, err)
				}
				if got, err := b.Get(k); got != nil || err != nil {
					return fmt.Errorf("Get(bucket %x) = %x, %v", k, got, err)
				}
				walk(prefix+hex.EncodeToString(k)+"/", sub)
				return nil
			}
			fmt.Fprintf(&out, "%s%x = %d %x\n", prefix, k, len(v), boltSha6(v))
			if got, err := b.Get(k); err != nil || !bytes.Equal(got, v) {
				return fmt.Errorf("Get(%x) differs from ForEach: %v", k, err)
			}
			if sub, err := b.Bucket(k); sub != nil || err != nil {
				return fmt.Errorf("Bucket(value %x) = %v, %v", k, sub, err)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	walk("", db.root)
	return out.String()
}

func boltSha6(v []byte) []byte { sum := sha256.Sum256(v); return sum[:6] }

// testdata/bolt-v1.db was written by go.etcd.io/bbolt v1.4.1 (TestWriteBoltReaderFixture in
// bolt_reader_bbolt_test.go, 1 KiB pages): branches, overflow values, nested, inline
// and empty buckets. Its dump is testdata/bolt-v1.dump.
func TestBoltReaderFixture(t *testing.T) {
	db, err := openBolt(filepath.Join("testdata", "bolt-v1.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	want, err := os.ReadFile(filepath.Join("testdata", "bolt-v1.dump"))
	if err != nil {
		t.Fatal(err)
	}
	if got := boltReaderDump(t, db); got != string(want) {
		t.Fatalf("dump differs from testdata/bolt-v1.dump:\n%s", got)
	}
	boltMeta, err := db.Bucket([]byte("meta"))
	if err != nil || boltMeta == nil {
		t.Fatal(boltMeta, err)
	}
	if v, err := boltMeta.Get([]byte("format")); err != nil || string(v) != "IXS1" {
		t.Fatalf("meta/format = %q, %v", v, err)
	}
	for _, missing := range []string{"", "a", "metb", "zzzz"} {
		if b, err := db.Bucket([]byte(missing)); b != nil || err != nil {
			t.Fatalf("Bucket(%q) = %v, %v", missing, b, err)
		}
		if v, err := boltMeta.Get([]byte(missing)); v != nil || err != nil {
			t.Fatalf("Get(%q) = %q, %v", missing, v, err)
		}
	}
}

// Damaged copies of the fixture return errors or partial views, never a panic.
func TestBoltReaderCorruptNoPanic(t *testing.T) {
	good, err := os.ReadFile(filepath.Join("testdata", "bolt-v1.db"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for i := 0; i < 400; i++ {
		bad := append([]byte(nil), good...)
		switch i % 4 {
		case 0:
			bad = bad[:len(bad)*i/400]
		default:
			for j := 0; j < 1+i%7; j++ {
				at := (i*7919 + j*104729) % len(bad)
				bad[at] ^= byte(1 + (i+j)%255)
			}
		}
		path := filepath.Join(dir, fmt.Sprint(i))
		if err := os.WriteFile(path, bad, 0o600); err != nil {
			t.Fatal(err)
		}
		db, err := openBolt(path)
		if err != nil {
			continue
		}
		var walk func(b *boltBucket)
		walk = func(b *boltBucket) {
			_ = b.ForEach(func(k, v []byte) error {
				if v == nil {
					if sub, err := b.Bucket(k); err == nil && sub != nil {
						walk(sub)
					}
				}
				_, _ = b.Get(k)
				return nil
			})
		}
		walk(db.root)
		db.Close()
	}
}
