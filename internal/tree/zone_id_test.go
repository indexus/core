package tree

import (
	"math/rand"
	"testing"
)

// ZoneID computes in place what MergeEncodings assembles from decoded slices.
// The two must agree on every collection and every location length, the root
// included: the id is the address contract shared with the JS client.
func TestZoneIDMatchesMergeEncodings(t *testing.T) {
	const alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ-_abcdefghijklmnopqrstuvwxyz"
	random := rand.New(rand.NewSource(1))
	name := func(n int) string {
		out := make([]byte, n)
		for i := range out {
			out[i] = alphabet[random.Intn(len(alphabet))]
		}
		if checkChars(string(out)) != nil {
			t.Fatalf("the test alphabet is not the store's: %q", out)
		}
		return string(out)
	}
	locations := []string{"", BASE64.Root()}
	for length := 1; length <= Width; length++ {
		for range 200 {
			locations = append(locations, name(length))
		}
	}
	for _, location := range locations {
		collection := name(Width)
		merged := location
		if merged == "" {
			merged = BASE64.Root()
		}
		raw, err := MergeEncodings(BASE64, BASE64, merged, collection)
		if err != nil || len(raw) != Size {
			t.Fatal(raw, err)
		}
		got, err := ZoneID(collection, location)
		if err != nil {
			t.Fatal(err)
		}
		if want := FromSlice(raw); got != want {
			t.Fatalf("collection %q location %q: got %x, want %x", collection, location, got, want)
		}
	}
	for _, bad := range [][2]string{{"short", "A"}, {name(Width), "not valid!"}, {name(Width), name(Width + 1)}} {
		if _, err := ZoneID(bad[0], bad[1]); err == nil {
			t.Fatalf("%q passed", bad)
		}
	}
}

func BenchmarkZoneID(b *testing.B) {
	b.ReportAllocs()
	for range b.N {
		if _, err := ZoneID("MemoryBench00001", "aaaaaaaaaaa"); err != nil {
			b.Fatal(err)
		}
	}
}
