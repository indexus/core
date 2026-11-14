package zonelog

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"hash/crc32"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A segment written with its tail in gob ("ZLS2") is rewritten once at
// open with the binary tail ("ZLS3"); its pages, records and sums are the
// same, and a second open changes nothing.
func TestGobSegmentTailIsUpgradedOnce(t *testing.T) {
	dir := t.TempDir()
	opt := Options{MemoryBytes: 128 << 10, NoSync: true}
	s := must(Open(dir, opt))
	rng := rand.New(rand.NewSource(2))
	o := oracle{}
	for i := range 3000 {
		r := Record{Collection: testCollection, Location: randomLocation(rng), ID: fmt.Sprint(i % 700), Metrics: []float64{float64(i), rng.Float64()}}
		if i%9 == 0 {
			r.Payload = bytes.Repeat([]byte{byte(i)}, 50)
		}
		must(s.Apply([]Mutation{{RequestID: fmt.Sprint("r", i), Record: r}}, nil))
		o.apply(r)
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	zones := []string{"@", "0", "L", "_", "0L", "g0"}
	checkStore(t, s, o, zones)
	s.Close()
	segs, _ := filepath.Glob(filepath.Join(dir, "*.seg"))
	if len(segs) == 0 {
		t.Fatal("no segment")
	}
	pages := map[string][]byte{}
	for _, path := range segs {
		pages[path] = toGobTail(t, path)
	}
	s = must(Open(dir, opt))
	checkStore(t, s, o, zones)
	s.Close()
	for _, path := range segs {
		raw := must(os.ReadFile(path))
		if !strings.HasSuffix(string(raw), "ZLS3") || !bytes.HasPrefix(raw, pages[path]) {
			t.Fatalf("%s: not upgraded in place", path)
		}
	}
	before := must(os.Stat(segs[0])).ModTime()
	s = must(Open(dir, opt))
	checkStore(t, s, o, zones)
	s.Close()
	if !must(os.Stat(segs[0])).ModTime().Equal(before) {
		t.Fatal("an upgraded segment was rewritten again")
	}
}

// toGobTail rewrites a segment's tail as the writer before ZLS3 did, and
// returns its pages.
func toGobTail(t *testing.T, path string) []byte {
	t.Helper()
	raw := must(os.ReadFile(path))
	at := binary.LittleEndian.Uint64(raw[len(raw)-footerLen:])
	tail := must(decodeTail(raw[at : len(raw)-footerLen]))
	var enc bytes.Buffer
	if err := gob.NewEncoder(&enc).Encode(tail); err != nil {
		t.Fatal(err)
	}
	out := append(bytes.Clone(raw[:at]), enc.Bytes()...)
	out = binary.LittleEndian.AppendUint64(out, at)
	out = binary.LittleEndian.AppendUint32(out, crc32.Checksum(enc.Bytes(), crcTable))
	if err := os.WriteFile(path, append(out, "ZLS2"...), 0o600); err != nil {
		t.Fatal(err)
	}
	return raw[:at]
}
