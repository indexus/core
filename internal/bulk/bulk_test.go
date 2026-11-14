package bulk

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func writeBatch(t *testing.T, dir string, rows []Row) Manifest {
	t.Helper()
	w, err := Create(dir, "veg", "A", 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if err := w.Add(r); err != nil {
			t.Fatal(err)
		}
	}
	m, err := w.Close()
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func readAll(dir string) ([]Row, error) {
	r, c, err := OpenDir(dir)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	var out []Row
	for {
		row, ok, err := r.Next()
		if err != nil || !ok {
			return out, err
		}
		row.Payload = slices.Clone(row.Payload)
		out = append(out, row)
	}
}

func sample(n int) []Row {
	var rows []Row
	for i := range n {
		rows = append(rows, Row{Location: fmt.Sprintf("A%05d", i), ID: "r", Metrics: []float64{float64(i), 0.5}, Payload: []byte(fmt.Sprintf(`{"i":%d}`, i))})
	}
	return rows
}

func TestRoundTripAcrossBlocks(t *testing.T) {
	dir := t.TempDir()
	rows := sample(BlockRows + 7)
	rows[3].Weight = 4
	m := writeBatch(t, dir, rows)
	if m.Records != int64(len(rows)) || m.Weight != float64(len(rows)+3) || m.ID() == "" {
		t.Fatalf("manifest %+v", m)
	}
	got, err := readAll(dir)
	if err != nil {
		t.Fatal(err)
	}
	for i := range rows {
		if got[i].Location != rows[i].Location || got[i].ID != rows[i].ID || got[i].Weight != rows[i].Weight || !slices.Equal(got[i].Metrics, rows[i].Metrics) || string(got[i].Payload) != string(rows[i].Payload) {
			t.Fatalf("row %d: %+v != %+v", i, got[i], rows[i])
		}
	}
}

func TestKeyOrderIsTheStoreOrder(t *testing.T) {
	// A zone before the zones below it, then the alphabet: digits, upper,
	// lower, '-', '_' (not ASCII, where '-' and '_' sort elsewhere).
	sorted := []string{"A", "A0", "A00", "A01", "A0z", "A1", "AZ", "Aa", "A-", "A_", "B"}
	for i := 1; i < len(sorted); i++ {
		if Compare(sorted[i-1], "x", sorted[i], "a") >= 0 {
			t.Fatalf("%s should sort before %s", sorted[i-1], sorted[i])
		}
	}
	if Compare("A", "a", "A", "b") >= 0 || Compare("A", "b", "A", "a") <= 0 {
		t.Fatal("ids sort as bytes")
	}
}

func TestWriterRefusesDisorderAndForeignRows(t *testing.T) {
	w, err := Create(t.TempDir(), "veg", "A", 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Add(Row{Location: "A1", ID: "x", Metrics: []float64{1}}); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []Row{
		{Location: "A1", ID: "x", Metrics: []float64{1}},
		{Location: "A0", ID: "y", Metrics: []float64{1}},
		{Location: "B1", ID: "z", Metrics: []float64{1}},
		{Location: "A2", ID: "z", Metrics: []float64{1, 2}},
	} {
		if err := w.Add(bad); err == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
}

// Every change to a written batch is found by the reader: a flipped byte in
// either file, a manifest that lies about a count or a sum.
func TestReaderFindsEveryCorruption(t *testing.T) {
	dir := t.TempDir()
	writeBatch(t, dir, sample(300))
	corrupt := func(name string, edit func([]byte) []byte) string {
		bad := t.TempDir()
		for _, f := range []string{ManifestFile, RowsFile, PayloadFile} {
			raw, err := os.ReadFile(filepath.Join(dir, f))
			if err != nil {
				t.Fatal(err)
			}
			if f == name {
				raw = edit(raw)
			}
			if err := os.WriteFile(filepath.Join(bad, f), raw, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return bad
	}
	flip := func(at int) func([]byte) []byte {
		return func(b []byte) []byte { b[at] ^= 1; return b }
	}
	cases := map[string]string{
		"rows header": corrupt(RowsFile, flip(5)),
		"rows body":   corrupt(RowsFile, flip(400)),
		"payload":     corrupt(PayloadFile, flip(10)),
		"count": corrupt(ManifestFile, func(b []byte) []byte {
			return []byte(strings.Replace(string(b), `"records": 300`, `"records": 301`, 1))
		}),
		"sum":   corrupt(ManifestFile, func(b []byte) []byte { return []byte(strings.Replace(string(b), `"weight": 300`, `"weight": 299`, 1)) }),
		"short": corrupt(PayloadFile, func(b []byte) []byte { return b[:len(b)-1] }),
	}
	for name, bad := range cases {
		if _, err := readAll(bad); err == nil {
			t.Errorf("%s: corruption not found", name)
		}
	}
}
