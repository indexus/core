package zonelog

import (
	"fmt"
	"testing"
)

func TestChildCountsMatchLiveRecordOracleAcrossSnapshotsAndReopen(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, Options{NoSync: true, MemoryBytes: 16 << 10})
	if err != nil {
		t.Fatal(err)
	}
	o := oracle{}
	check := func(sn *Snapshot, expected oracle) {
		t.Helper()
		for _, zone := range []string{"@", "0", "A", "A0", "z", "missing"} {
			got, err := sn.ChildCounts(testCollection, zone)
			if err != nil {
				t.Fatal(err)
			}
			want := expected.children(zone)
			for i := range got {
				if got[i] != want[i].Count {
					t.Fatalf("zone=%s slot=%d got=%d want=%d", zone, i, got[i], want[i].Count)
				}
			}
		}
	}
	for round := range 8 {
		var batch []Record
		for i := range 128 {
			r := Record{Collection: testCollection, Location: string(alphabet[i%64]) + "0", ID: fmt.Sprint(i), Metrics: []float64{float64(round), 1}, Deleted: round%3 == 2 && i%2 == 0}
			batch = append(batch, r)
		}
		old := s.Snapshot()
		expected := oracle{}
		for k, v := range o {
			expected[k] = v
		}
		if err := s.Apply(batch); err != nil {
			t.Fatal(err)
		}
		for _, r := range batch {
			o.apply(r)
		}
		check(old, expected)
		old.Close()
		now := s.Snapshot()
		check(now, o)
		now.Close()
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(dir, Options{NoSync: true, MemoryBytes: 16 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	now := s.Snapshot()
	defer now.Close()
	check(now, o)
}
