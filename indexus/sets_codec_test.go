package indexus

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"testing"
)

func TestSetsBinaryWireFixture(t *testing.T) {
	set := NewSet()
	set.Put("a", NewAbelian(3, []float64{0, 0, 12, 2.5, 0}))
	body, err := EncodeSets(map[string]*Set{"@": set}, []string{"@"}, 16, SetWireProperties())
	if err != nil {
		t.Fatal(err)
	}
	// Depth 1, one key, four column widths, key, then MSB-first packed columns.
	want := []byte{0, 0, 0, 0, 1, 2, 4, 22, 0, 'a', 0xc0, 0xc0, 0x98, 0x96, 0x80}
	if !bytes.Equal(body, want) {
		t.Fatalf("wire bytes %x, want %x", body, want)
	}
	decoded, err := DecodeSetsBinary(want, 4)
	if err != nil {
		t.Fatal(err)
	}
	if a := decoded["a"]; a == nil || a.Count() != 3 || a.Metric(2) != 12 || a.Metric(3) != 2.5 || a.Metric(4) != 0 {
		t.Fatalf("decoded %v", a)
	}
}

func TestSetsDecodersRejectUnbackedSizes(t *testing.T) {
	// Redirect count must be bounded by bytes present, before allocating entries.
	for _, count := range []uint32{1, 1 << 20, ^uint32(0)} {
		frame := []byte{'I', 'X', 'S', '1', 0, 0, 0, 0}
		binary.BigEndian.PutUint32(frame[4:], count)
		if _, _, _, err := DecodeSetsEnvelope(frame); err == nil {
			t.Fatal("unbacked redirect count accepted", count)
		}
	}
	for _, body := range [][]byte{
		{0, 255, 255, 255, 255, 0}, // More keys than available bytes.
		{0, 0, 0, 0, 1, 255, 'a'},  // Column width exceeding a machine integer.
		{0, 0, 0, 0, 1, 8, 'a'},    // Missing packed column.
	} {
		if _, err := DecodeSetsBinary(body, 1); err == nil {
			t.Fatalf("malformed sets accepted: %x", body)
		}
	}
}

func TestSetsBinaryMultipleDepthsAndDuplicateKeys(t *testing.T) {
	left, right := NewSet(), NewSet()
	left.Put("a", NewAbelian(2, []float64{0, 0, 3, 0.25, 0.5}))
	left.Put("abcd:first", NewAbelian(1, []float64{0, 0, 7, 0.125, 0.25}))
	right.Put("abcd:second", NewAbelian(4, []float64{0, 0, 11, 0.5, 0.75}))
	body, err := EncodeSets(map[string]*Set{"left": left, "right": right}, []string{"left", "right", "missing"}, 3, SetWireProperties())
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeSetsBinary(body, 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("keys %v", got)
	}
	for key, want := range map[string]*Abelian{"a": NewAbelian(2, []float64{0, 0, 3, 0.25, 0.5}), "abc": NewAbelian(5, []float64{0, 0, 18, 0.625, 1})} {
		if got[key] == nil || !got[key].IsEqual(want) {
			t.Fatalf("%s: got %v want %v", key, got[key], want)
		}
	}
	empty, err := EncodeSets(nil, []string{"missing"}, 16, SetWireProperties())
	if err != nil || empty != nil {
		t.Fatal("empty encoding changed", empty, err)
	}
}

func FuzzSetsDecoders(f *testing.F) {
	f.Add([]byte{'I', 'X', 'S', '1', 255, 255, 255, 255})
	f.Add([]byte{0, 0, 0, 0, 1, 2, 4, 22, 0, 'a', 0xc0, 0xc0, 0x98, 0x96, 0x80})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, body []byte) {
		// Counts and widths from peers must never panic or allocate from an
		// unbacked header; ordinary truncation is returned as an error.
		_, _, _, _ = DecodeSetsEnvelope(body)
		_, _ = DecodeSetsBinary(body, 4)
	})
}

func TestPackedInterleavedColumns(t *testing.T) {
	for _, stride := range []int{1, 2, 4, 5} {
		for _, width := range []int{0, 1, 7, 13, 32} {
			t.Run(fmt.Sprintf("columns-%d-width-%d", stride, width), func(t *testing.T) {
				const count = 67 // Cross byte boundaries and growth thresholds.
				values := make([]int, count*stride)
				mask := int((uint64(1) << width) - 1)
				for i := range values {
					values[i] = (i*31 + 7) & mask
				}
				for column := range stride {
					encoded := appendPackedInts([]byte{0xaa}, values[column:], stride, width)
					decoded, consumed, err := decodePackedInts(encoded, 1, count, width)
					want := make([]int, count)
					for row := range count {
						want[row] = values[row*stride+column]
					}
					if err != nil || consumed != len(encoded)-1 || !slices.Equal(decoded, want) {
						t.Fatalf("column %d: decoded %v, want %v, consumed %d, error %v", column, decoded, want, consumed, err)
					}
				}
			})
		}
	}
}
