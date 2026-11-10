package storage

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"reflect"
	"testing"
)

func TestOfflineExportPreservesContentAndTombstones(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.db")
	s := openTestData(t, path, "D")
	initTestCausal(t, s)
	want := []Record{{Collection: "demo", Location: "a", ID: "one", Metrics: []float64{1, 2}, Payload: json.RawMessage(`{"v":"content"}`)}, {Collection: "demo", Location: "b", ID: "two", Deleted: true}}
	if err := s.SeedLocalRecords(want); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	counts, err := ExportOfflineRecords(path, &out)
	if err != nil {
		t.Fatal(err)
	}
	if counts["demo"] != 2 {
		t.Fatal(counts)
	}
	decoder := json.NewDecoder(&out)
	for _, expected := range want {
		var actual Record
		if err := decoder.Decode(&actual); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(actual, expected) {
			t.Fatalf("got %+v want %+v", actual, expected)
		}
	}
	if _, err := ExportOfflineRecords(path, exportFailure{}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("writer error lost: %v", err)
	}
}

type exportFailure struct{}

func (exportFailure) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }
