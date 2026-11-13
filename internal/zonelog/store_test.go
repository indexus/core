package zonelog

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"testing"
)

const testCollection = "0AABCDEFGH123456"

// oracle is the store's expected content: live records by location and id.
type oracle map[string]Record

func (o oracle) apply(r Record) {
	key := r.Location + "\x00" + r.ID
	if r.Deleted {
		delete(o, key)
		return
	}
	if r.Weight == 0 {
		r.Weight = 1
	}
	o[key] = r
}

// children computes what Children must return, by brute force.
func (o oracle) children(zone string) (out [65]Sum) {
	prefix := strings.TrimPrefix(zone, "@")
	for _, r := range o {
		if !strings.HasPrefix(r.Location, prefix) && r.Location != "@" || r.Location == "@" && prefix != "" {
			continue
		}
		i := 0
		if rest := strings.TrimPrefix(r.Location, "@")[len(prefix):]; rest != "" {
			i = 1 + strings.IndexByte(alphabet, rest[0])
		}
		out[i].Count++
		out[i].Weight += r.Weight
		for len(out[i].Metrics) < len(r.Metrics) {
			out[i].Metrics = append(out[i].Metrics, 0)
		}
		for j, v := range r.Metrics {
			out[i].Metrics[j] += v
		}
	}
	return out
}

func checkStore(t *testing.T, s *Store, o oracle, zones []string) {
	t.Helper()
	for _, zone := range zones {
		got, err := s.Children(testCollection, zone)
		if err != nil {
			t.Fatal(err)
		}
		want := o.children(zone)
		for i := range want {
			if got[i].Count != want[i].Count || math.Abs(got[i].Weight-want[i].Weight) > 1e-6 {
				t.Fatalf("zone %q child %d: got count %d weight %v, want %d %v", zone, i, got[i].Count, got[i].Weight, want[i].Count, want[i].Weight)
			}
			for j, v := range want[i].Metrics {
				if math.Abs(got[i].Metrics[j]-v) > 1e-6 {
					t.Fatalf("zone %q child %d metric %d: got %v, want %v", zone, i, j, got[i].Metrics[j], v)
				}
			}
		}
		var keys, wantKeys []string
		err = s.Scan(testCollection, zone, false, func(r Record) bool {
			want, ok := o[r.Location+"\x00"+r.ID]
			if !ok || !bytes.Equal(want.Payload, r.Payload) || fmt.Sprint(want.Metrics) != fmt.Sprint(r.Metrics) {
				t.Fatalf("scan %q: unexpected record %+v (want %+v)", zone, r, want)
			}
			keys = append(keys, r.Location+"\x00"+r.ID)
			return true
		})
		if err != nil {
			t.Fatal(err)
		}
		prefix := strings.TrimPrefix(zone, "@")
		for key, r := range o {
			if prefix == "" || r.Location != "@" && strings.HasPrefix(r.Location, prefix) {
				wantKeys = append(wantKeys, key)
			}
		}
		sort.Strings(keys)
		sort.Strings(wantKeys)
		if fmt.Sprint(keys) != fmt.Sprint(wantKeys) {
			t.Fatalf("scan %q: %d records, want %d", zone, len(keys), len(wantKeys))
		}
	}
	for key, want := range o {
		if rand.Intn(20) != 0 {
			continue
		}
		got, ok, err := s.Get(testCollection, want.Location, want.ID)
		if err != nil || !ok || !bytes.Equal(got.Payload, want.Payload) {
			t.Fatalf("get %q: %v %v", key, ok, err)
		}
	}
}

func randomLocation(rng *rand.Rand) string {
	depth := rng.Intn(4)
	if depth == 0 {
		return "@"
	}
	b := make([]byte, depth)
	for i := range b {
		b[i] = alphabet[rng.Intn(4)*21] // few distinct characters: zones fill up
	}
	return string(b)
}

// Inserts, replaces, deletes and re-inserts across many flushes and merges:
// reads and zone sums equal a brute-force model, before and after reopening.
func TestRandomMutationsMatchModel(t *testing.T) {
	dir := t.TempDir()
	opt := Options{MemBytes: 16 << 10, CacheBytes: 256 << 10, LogRetain: 64 << 10, NoSync: true}
	s, err := Open(dir, opt)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(1))
	o := oracle{}
	zones := []string{"@", "0", "L", "_", "0L", "g0", "__", "LgL"}
	for step := range 6000 {
		var batch []Mutation
		for range 1 + rng.Intn(4) {
			r := Record{Collection: testCollection, Location: randomLocation(rng), ID: fmt.Sprint(rng.Intn(400))}
			switch rng.Intn(10) {
			case 0, 1:
				r.Deleted = true
			default:
				r.Metrics = []float64{float64(rng.Intn(100)), rng.Float64()}[:rng.Intn(3)]
				r.Payload = bytes.Repeat([]byte{byte(step)}, rng.Intn(3)*rng.Intn(300))
				if rng.Intn(8) == 0 {
					r.Weight = float64(1 + rng.Intn(5))
				}
			}
			batch = append(batch, Mutation{fmt.Sprintf("r%d-%d", step, len(batch)), r})
		}
		res, err := s.Apply(batch)
		if err != nil {
			t.Fatal(err)
		}
		for i, m := range batch {
			_, existed := o[m.Record.Location+"\x00"+m.Record.ID]
			if res[i].Applied && (res[i].Previous != nil) != existed {
				t.Fatalf("step %d: previous %v, existed %v", step, res[i].Previous, existed)
			}
			o.apply(m.Record)
		}
		if step%1500 == 1499 {
			checkStore(t, s, o, zones)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			if s, err = Open(dir, opt); err != nil {
				t.Fatal(err)
			}
			checkStore(t, s, o, zones)
		}
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	checkStore(t, s, o, zones)
	st := s.Stats()
	if st.Segments == 0 || st.Segments > 12 {
		t.Fatalf("segments after merges: %d", st.Segments)
	}
	t.Logf("%d live records, %+v", len(o), st)
	s.Close()
}

// A retry returns the first result and writes nothing; the same request id
// with other bytes is a conflict; beyond the window an equal record is still
// a no-op.
func TestRetryAndConflict(t *testing.T) {
	s, err := Open(t.TempDir(), Options{Window: 4, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	rec := Record{Collection: testCollection, Location: "ab", ID: "1", Metrics: []float64{3}}
	first, _ := s.Apply([]Mutation{{"req", rec}})
	again, err := s.Apply([]Mutation{{"req", rec}})
	if err != nil || again[0].Applied || again[0].Seq != first[0].Seq {
		t.Fatalf("retry: %+v %v", again, err)
	}
	other := rec
	other.Metrics = []float64{4}
	if _, err := s.Apply([]Mutation{{"req", other}}); err != ErrConflict {
		t.Fatalf("conflict: %v", err)
	}
	for i := range 8 { // push "req" out of the window
		s.Apply([]Mutation{{fmt.Sprint("fill", i), Record{Collection: testCollection, Location: "zz", ID: fmt.Sprint(i)}}})
	}
	late, err := s.Apply([]Mutation{{"req", rec}})
	if err != nil || late[0].Applied || late[0].Seq != first[0].Seq {
		t.Fatalf("late retry: %+v %v", late, err)
	}
}

// A zone moves between two stores as an exported segment plus the log tail,
// and the receiver ends with the same sums and records.
func TestExportIngestAndReplay(t *testing.T) {
	opt := Options{MemBytes: 8 << 10, NoSync: true}
	src, _ := Open(t.TempDir(), opt)
	dst, _ := Open(t.TempDir(), opt)
	defer src.Close()
	defer dst.Close()
	o := oracle{}
	write := func(s *Store, i int, loc string) {
		r := Record{Collection: testCollection, Location: loc, ID: fmt.Sprint(i % 300), Metrics: []float64{float64(i)}, Payload: []byte(loc)}
		r.Deleted = i%7 == 0
		if _, err := s.Apply([]Mutation{{fmt.Sprint("w", i), r}}); err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(loc, "a") {
			o.apply(r)
		}
	}
	for i := range 2000 {
		write(src, i, []string{"a", "ab", "aZ_", "b", "@"}[i%5])
	}
	staged := t.TempDir()
	seq, err := src.Export(testCollection, "a", staged)
	if err != nil {
		t.Fatal(err)
	}
	for i := 2000; i < 2300; i++ { // writes during the copy
		write(src, i, []string{"a", "ab", "aZ_", "b", "@"}[i%5])
	}
	if err := dst.Ingest(testCollection, staged); err != nil {
		t.Fatal(err)
	}
	var tail []Mutation
	ok, err := src.Since(testCollection, "a", seq, func(request string, r Record) { tail = append(tail, Mutation{request, r}) })
	if err != nil || !ok || len(tail) == 0 {
		t.Fatalf("replay: %v %v %d", ok, err, len(tail))
	}
	if _, err := dst.Apply(tail); err != nil {
		t.Fatal(err)
	}
	checkStore(t, dst, o, []string{"a", "ab"})
	got, _ := dst.Children(testCollection, "@")
	if got[0].Count != 0 || got[1+strings.IndexByte(alphabet, 'b')].Count != 0 {
		t.Fatalf("receiver holds records outside the zone: %+v", got[0])
	}
}

func TestZoneRangeBounds(t *testing.T) {
	for _, c := range []struct{ zone, in, out string }{
		{"a", "a", "b"}, {"a", "a__", "b"}, {"a_", "a_0", "b"}, {"__", "___", "_-"}, {"@", "_", ""}, {"a0", "a0", "a"},
	} {
		lo, hi, err := zoneRange(3, c.zone)
		if err != nil {
			t.Fatal(err)
		}
		in, _ := makeKey(3, c.in, "x")
		if bytes.Compare(in, lo) < 0 || bytes.Compare(in, hi) >= 0 {
			t.Errorf("zone %q should hold %q", c.zone, c.in)
		}
		if c.out != "" {
			out, _ := makeKey(3, c.out, "x")
			if bytes.Compare(out, lo) >= 0 && bytes.Compare(out, hi) < 0 {
				t.Errorf("zone %q should not hold %q", c.zone, c.out)
			}
		}
	}
	bits, depth, _ := locBits("pQrStUv-_0")
	if got := locString(bits[:], depth); got != "pQrStUv-_0" {
		t.Errorf("location round trip: %q", got)
	}
}
