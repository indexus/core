package indexus

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// setsBlock mirrors basic.json, the expectation written by reference.py.
type setsBlock struct {
	Sections  []setsBlockSectionView `json:"sections"`
	Redirects []setsBlockRedirect    `json:"redirects"`
}

type setsBlockSectionView struct {
	Parent      string      `json:"parent"`
	SuffixChars int         `json:"suffixChars"`
	KeyWords    int         `json:"keyWords"`
	MetricCount int         `json:"metricCount"`
	Revision    uint32      `json:"revision"`
	MetricBytes int         `json:"metricBytes"`
	Suffixes    []string    `json:"suffixes"`
	Keys        []uint32    `json:"keys"`
	Count       []uint32    `json:"count"`
	Metrics     [][]float64 `json:"metrics"`
}

type setsBlockRedirect struct {
	Location string `json:"location"`
	Name     string `json:"name"`
	IP       string `json:"ip"`
	Port     int    `json:"port"`
}

// DecodeSetsBlock is the test-side reader of the contract. Production clients
// decode IXB2 in sdk-js; the node only encodes it.
func DecodeSetsBlock(buf []byte) (setsBlock, error) {
	var out setsBlock
	if len(buf) < setsBlockHeaderBytes || !bytes.Equal(buf[:4], setsBlockMagic[:]) {
		return out, fmt.Errorf("sets block: bad magic")
	}
	if binary.LittleEndian.Uint16(buf[4:]) != setsBlockHeaderBytes {
		return out, fmt.Errorf("sets block: bad header size")
	}
	f64 := binary.LittleEndian.Uint16(buf[6:])&setsBlockFlagF64 != 0
	sectionCount := int(binary.LittleEndian.Uint32(buf[8:]))
	offset := setsBlockHeaderBytes
	for s := 0; s < sectionCount; s++ {
		if len(buf)-offset < setsBlockSectionBytes {
			return out, fmt.Errorf("sets block: truncated section header")
		}
		size := int(binary.LittleEndian.Uint32(buf[offset:]))
		kind := binary.LittleEndian.Uint16(buf[offset+4:])
		if size < setsBlockSectionBytes || size%4 != 0 || size > len(buf)-offset {
			return out, fmt.Errorf("sets block: section overruns body")
		}
		start := offset + setsBlockSectionBytes
		body := buf[start : offset+size]
		offset += size
		var err error
		switch kind {
		case setsBlockKindRows:
			var section setsBlockSectionView
			section, err = decodeSetsBlockRows(body, start, f64)
			out.Sections = append(out.Sections, section)
		case setsBlockKindRedirect:
			out.Redirects, err = decodeSetsBlockRedirects(body)
		}
		if err != nil {
			return out, err
		}
	}
	return out, nil
}

// start is where body begins in the whole block: f64 metrics are aligned on
// 8 bytes from there.
func decodeSetsBlockRows(body []byte, start int, f64 bool) (setsBlockSectionView, error) {
	var section setsBlockSectionView
	section.MetricBytes = 4
	if f64 {
		section.MetricBytes = 8
	}
	if len(body) < setsBlockRowsBytes {
		return section, fmt.Errorf("sets block: truncated rows header")
	}
	n := int(binary.LittleEndian.Uint32(body))
	parentLength := int(body[4])
	section.SuffixChars = int(body[5])
	section.KeyWords = int(body[6])
	section.MetricCount = int(body[7])
	section.Revision = binary.LittleEndian.Uint32(body[8:])
	if section.KeyWords != setsBlockKeyWords(section.SuffixChars) {
		return section, fmt.Errorf("sets block: keyWords %d for %d chars", section.KeyWords, section.SuffixChars)
	}
	at := setsBlockRowsBytes + pad4(parentLength)
	metricsAt := at + 4*n*(section.KeyWords+1)
	if f64 && section.MetricCount > 0 {
		metricsAt = pad8(start+metricsAt) - start
	}
	if n < 1 || len(body) != metricsAt+section.MetricBytes*n*section.MetricCount {
		return section, fmt.Errorf("sets block: rows do not fill the section")
	}
	section.Parent = string(body[setsBlockRowsBytes : setsBlockRowsBytes+parentLength])
	read := func(count int) []uint32 {
		values := make([]uint32, count)
		for i := range values {
			values[i] = binary.LittleEndian.Uint32(body[at:])
			at += 4
		}
		return values
	}
	section.Keys = read(n * section.KeyWords)
	section.Count = read(n)
	for ; at < metricsAt; at++ {
		if body[at] != 0 {
			return section, fmt.Errorf("sets block: non-zero padding")
		}
	}
	section.Metrics = [][]float64{}
	for j := 0; j < section.MetricCount; j++ {
		column := make([]float64, n)
		for i := range column {
			if f64 {
				column[i] = math.Float64frombits(binary.LittleEndian.Uint64(body[at:]))
			} else {
				column[i] = float64(math.Float32frombits(binary.LittleEndian.Uint32(body[at:])))
			}
			at += section.MetricBytes
		}
		section.Metrics = append(section.Metrics, column)
	}
	section.Suffixes = make([]string, n)
	for i := range section.Suffixes {
		section.Suffixes[i] = unpackSetsBlockKey(section.Keys[i*section.KeyWords:(i+1)*section.KeyWords], section.SuffixChars)
	}
	return section, nil
}

func unpackSetsBlockKey(words []uint32, chars int) string {
	var b strings.Builder
	for i := 0; i < chars; i++ {
		bit := 6 * i
		value := 0
		for k := 0; k < 6; k++ {
			position := bit + k
			value = value<<1 | int(words[position/32]>>(31-position%32)&1)
		}
		b.WriteString(BASE64.CharAt(value))
	}
	return b.String()
}

func decodeSetsBlockRedirects(body []byte) ([]setsBlockRedirect, error) {
	if len(body) < 4 {
		return nil, fmt.Errorf("sets block: truncated redirects")
	}
	count := int(binary.LittleEndian.Uint32(body))
	at := 4
	out := make([]setsBlockRedirect, 0, count)
	for i := 0; i < count; i++ {
		if len(body)-at < 8 {
			return nil, fmt.Errorf("sets block: truncated redirect")
		}
		lengths := [3]int{}
		for k := range lengths {
			lengths[k] = int(binary.LittleEndian.Uint16(body[at+2*k:]))
		}
		port := int(binary.LittleEndian.Uint16(body[at+6:]))
		total := pad4(8 + lengths[0] + lengths[1] + lengths[2])
		if total > len(body)-at {
			return nil, fmt.Errorf("sets block: truncated redirect strings")
		}
		text := body[at+8:]
		out = append(out, setsBlockRedirect{
			Location: string(text[:lengths[0]]),
			Name:     string(text[lengths[0] : lengths[0]+lengths[1]]),
			IP:       string(text[lengths[0]+lengths[1] : lengths[0]+lengths[1]+lengths[2]]),
			Port:     port,
		})
		at += total
	}
	return out, nil
}

func setsFrom(rows map[string]*Abelian) *Set {
	set := NewSet()
	for key, value := range rows {
		set.Put(key, value)
	}
	return set
}

// basicSetsBlockInput is BASIC from testdata/sets_block/reference.py.
func basicSetsBlockInput() (map[string]*Set, []string, []SetsRedirect) {
	sets := map[string]*Set{
		"@": setsFrom(map[string]*Abelian{
			"7":  NewAbelian(3, []float64{10, 2.5}),
			"a":  NewAbelian(1, []float64{4}),
			"7a": NewAbelian(2, []float64{1, 0.25, 7}),
			"_-": NewAbelian(5, nil),
		}),
		"7": setsFrom(map[string]*Abelian{
			"7B":      NewAbelian(4, []float64{1.5}),
			"7B:ref1": NewAbelian(1, []float64{0.5}),
			"7C":      NewAbelian(2, []float64{123456.789}),
			"7Bxyz":   NewAbelian(1, []float64{3}),
		}),
	}
	redirects := []SetsRedirect{{Location: "a", Name: "peerA", IP: "10.0.0.2", Port: 21000}}
	return sets, []string{"@", "7"}, redirects
}

// edgesSetsBlockInput is EDGES from testdata/sets_block/reference.py.
func edgesSetsBlockInput() (map[string]*Set, []string, []SetsRedirect) {
	sets := map[string]*Set{
		"7B": setsFrom(map[string]*Abelian{
			"7B":       NewAbelian(2, []float64{1}),
			"7B:r2":    NewAbelian(1, []float64{2, 3}),
			"7Babcdef": NewAbelian(1, []float64{1, 2, 3, 4, 5}),
			"7Bzzzzz_": NewAbelian(3, []float64{0.5}),
			"7C":       NewAbelian(1, []float64{9}),
			"c9":       NewAbelian(4, []float64{8}),
			"c9:x":     NewAbelian(1, nil),
		}),
		"@": setsFrom(map[string]*Abelian{
			"0123456789ABCDEFGHIJKLMNOPQRSTUV":  NewAbelian(1, []float64{1}),
			"0123456789ABCDEFGHIJKLMNOPQRSTUVW": NewAbelian(2, []float64{2, 1}),
			"_":                                 NewAbelian(1, []float64{-1.5}),
		}),
		"b": setsFrom(map[string]*Abelian{
			"bQ":  NewAbelian(1, []float64{1e12, 0.1}),
			"b-_": NewAbelian(2, []float64{3e5, 1.5e7, 16777217}),
		}),
	}
	return sets, []string{"7B", "@", "b"}, nil
}

// dvfSetsBlockInput is DVF from testdata/sets_block/reference.py.
func dvfSetsBlockInput() (map[string]*Set, []string, []SetsRedirect) {
	sets := map[string]*Set{
		"u0": setsFrom(map[string]*Abelian{
			"u0A": NewAbelian(1, []float64{189056.0, 34.0, 5560.470588235294, 135.74761759038387, 183.12291497781908}),
			"u0B": NewAbelian(1, []float64{133365.0, 86.0, 1550.7558139534883, 136.6010415690312, 179.2485833346568}),
			"u0C": NewAbelian(3, []float64{2286068.0, 616.0, 11598.584995319996, 407.7495272404708, 549.9689999152474}),
			"u0D": NewAbelian(250, []float64{98538282.0, 40373.0, 916104.7833720458, 34045.66122428856, 45711.71846422679}),
			"u0E": NewAbelian(40000, []float64{15206604138.0, 6608310.0, 130492857.77623127, 5440081.885141663, 7320566.159935768}),
			"u0F": NewAbelian(200000, []float64{76030951788.0, 33002614.0, 652558071.3831596, 27200705.161940936, 36599995.199505344}),
			"u0G": NewAbelian(290000, []float64{1012345678901.0, 43210987.0, 6672345678.25, 39672000.123456, 52867000.654321}),
		}),
	}
	return sets, []string{"u0"}, nil
}

// alignSetsBlockInput is ALIGN from testdata/sets_block/reference.py.
func alignSetsBlockInput() (map[string]*Set, []string, []SetsRedirect) {
	sets := map[string]*Set{
		"@": setsFrom(map[string]*Abelian{
			"a":   NewAbelian(1, []float64{0.1}),
			"bC":  NewAbelian(2, []float64{1e300, -2.5e-300}),
			"dEf": NewAbelian(5, nil),
		}),
		"X": setsFrom(map[string]*Abelian{
			"X1":  NewAbelian(3, nil),
			"XYZ": NewAbelian(1, []float64{16777217, 1, 2}),
		}),
		"ab": setsFrom(map[string]*Abelian{
			"abc":      NewAbelian(1, []float64{3}),
			"abcdefgh": NewAbelian(2, []float64{123456.789, 0.5}),
		}),
		"q_-9Z": setsFrom(map[string]*Abelian{
			"q_-9Z0": NewAbelian(4, []float64{1.0 / 3.0}),
		}),
	}
	redirects := []SetsRedirect{{Location: "X", Name: "peerX", IP: "10.0.0.3", Port: 21001}}
	return sets, []string{"@", "X", "ab", "q_-9Z"}, redirects
}

// The golden files are written by reference.py from the contract alone; the
// same files are decoded by sdk-js/src/wire/block.test.mjs.
func TestSetsBlockMatchesReferenceGolden(t *testing.T) {
	cases := map[string]struct {
		input func() (map[string]*Set, []string, []SetsRedirect)
		width SetsBlockMetrics
	}{
		"basic":     {basicSetsBlockInput, SetsBlockF32},
		"edges":     {edgesSetsBlockInput, SetsBlockF32},
		"dvf":       {dvfSetsBlockInput, SetsBlockF32},
		"basic-f64": {basicSetsBlockInput, SetsBlockF64},
		"align-f64": {alignSetsBlockInput, SetsBlockF64},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join("testdata", "sets_block")
			golden, err := os.ReadFile(filepath.Join(dir, name+".bin"))
			if err != nil {
				t.Fatal(err)
			}
			sets, locations, redirects := c.input()
			for range 8 {
				body, err := EncodeSetsBlock(sets, locations, SetsPrecision, redirects, c.width)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(body, golden) {
					t.Fatalf("encoded block differs from reference.py:\n got %x\nwant %x", body, golden)
				}
				if cap(body) != len(body) {
					t.Fatalf("output buffer sized %d for %d bytes", cap(body), len(body))
				}
			}

			raw, err := os.ReadFile(filepath.Join(dir, name+".json"))
			if err != nil {
				t.Fatal(err)
			}
			var want setsBlock
			if err := json.Unmarshal(raw, &want); err != nil {
				t.Fatal(err)
			}
			if len(want.Redirects) == 0 {
				want.Redirects = nil
			}
			got, err := DecodeSetsBlock(golden)
			if err != nil {
				t.Fatal(err)
			}
			gotJSON, _ := json.Marshal(got)
			wantJSON, _ := json.Marshal(want)
			if !bytes.Equal(gotJSON, wantJSON) {
				t.Fatalf("decoded %s.bin differs from %s.json:\n got %s\nwant %s", name, name, gotJSON, wantJSON)
			}
		})
	}
}

func TestSetsBlockKeyPacking(t *testing.T) {
	var words [setsBlockMaxKeyWords]uint32
	if !packSetsBlockKey(&words, "7a") || words[0] != 0x1E400000 {
		t.Fatalf("suffix 7a packed as %#x", words[0])
	}
	full := strings.Repeat("_", SetsPrecision)
	words = [setsBlockMaxKeyWords]uint32{}
	if !packSetsBlockKey(&words, full) {
		t.Fatal("full-precision key rejected")
	}
	k := setsBlockKeyWords(SetsPrecision)
	if k != setsBlockMaxKeyWords || unpackSetsBlockKey(words[:k], SetsPrecision) != full {
		t.Fatalf("full-precision key does not round trip: %x", words)
	}
	words = [setsBlockMaxKeyWords]uint32{}
	packSetsBlockKey(&words, full[:SetsPrecision-1])
	if words[k-1] != 0xFFFFFFC0 {
		t.Fatalf("unused low bits must stay zero: %#x", words[k-1])
	}
	if packSetsBlockKey(&words, "a@") {
		t.Fatal("character outside the routing alphabet accepted")
	}
}

func TestSetsBlockEdges(t *testing.T) {
	empty, err := EncodeSetsBlock(nil, []string{"missing"}, SetsPrecision, nil, SetsBlockF32)
	if err != nil {
		t.Fatal(err)
	}
	if decoded, err := DecodeSetsBlock(empty); err != nil || len(empty) != setsBlockHeaderBytes || len(decoded.Sections) != 0 {
		t.Fatalf("empty block = %x, %v", empty, err)
	}
	sets := map[string]*Set{"ab": setsFrom(map[string]*Abelian{
		"ab":  NewAbelian(1, []float64{1}),
		"abc": NewAbelian(2, nil),
		"zz":  NewAbelian(3, nil),
	})}
	body, err := EncodeSetsBlock(sets, []string{"ab"}, SetsPrecision, nil, SetsBlockF32)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeSetsBlock(body)
	if err != nil {
		t.Fatal(err)
	}
	var shape []string
	for _, s := range decoded.Sections {
		shape = append(shape, fmt.Sprintf("%s/%d/%v/%d", s.Parent, s.SuffixChars, s.Suffixes, s.MetricCount))
	}
	// The self-key is a zero-character suffix; a key outside its parent is
	// sent whole under parentLength 0, after the parent's own sections.
	if got := strings.Join(shape, " "); got != "ab/0/[]/1 ab/1/[c]/0 /2/[zz]/0" {
		t.Fatalf("sections = %s", got)
	}
	if _, err := EncodeSetsBlock(sets, []string{"ab"}, SetsPrecision+1, nil, SetsBlockF32); err == nil {
		t.Fatal("precision beyond SetsPrecision accepted")
	}
	bad := map[string]*Set{"@": setsFrom(map[string]*Abelian{"a@": NewAbelian(1, nil)})}
	if _, err := EncodeSetsBlock(bad, []string{"@"}, SetsPrecision, nil, SetsBlockF32); err == nil {
		t.Fatal("key outside the routing alphabet accepted")
	}
	for _, corrupt := range [][]byte{body[:15], append([]byte("IXB1"), body[4:]...), body[:len(body)-4]} {
		if _, err := DecodeSetsBlock(corrupt); err == nil {
			t.Fatalf("corrupt block accepted: %x", corrupt)
		}
	}
}

// TestSetsBlockMatchesV1 checks that both encodings of one read agree on
// counts and on metrics 2, 3 and 4, the only ones v1 carries.
func TestSetsBlockMatchesV1(t *testing.T) {
	random := rand.New(rand.NewSource(20261113))
	alphabet := "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_"
	word := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = alphabet[random.Intn(len(alphabet))]
		}
		return string(b)
	}
	for round := 0; round < 32; round++ {
		sets := map[string]*Set{}
		locations := []string{"@"}
		for range 3 {
			locations = append(locations, word(1+random.Intn(4)))
		}
		for _, location := range locations {
			parent := strings.TrimPrefix(location, "@")
			rows := map[string]*Abelian{}
			for range 1 + random.Intn(200) {
				key := parent + word(1+random.Intn(40))
				switch random.Intn(8) {
				case 0:
					key = word(1 + random.Intn(6))
				case 1:
					key += ":" + word(4)
				}
				metrics := make([]float64, random.Intn(6))
				for j := range metrics {
					metrics[j] = float64(random.Intn(1<<20)) + random.Float64()
				}
				if len(metrics) > 2 {
					metrics[2] = math.Floor(metrics[2])
				}
				rows[key] = NewAbelian(1+random.Intn(1000), metrics)
			}
			sets[location] = setsFrom(rows)
		}

		v1Body, err := EncodeSets(sets, locations, SetsPrecision, SetWireProperties())
		if err != nil {
			t.Fatal(err)
		}
		v1, err := DecodeSetsBinary(v1Body, SetsPropertyCount)
		if err != nil {
			t.Fatal(err)
		}
		blockBody, err := EncodeSetsBlock(sets, locations, SetsPrecision, nil, SetsBlockF32)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := DecodeSetsBlock(blockBody)
		if err != nil {
			t.Fatal(err)
		}
		block := map[string]*Abelian{}
		for _, section := range decoded.Sections {
			for i, suffix := range section.Suffixes {
				metrics := make([]float64, section.MetricCount)
				for j := range metrics {
					metrics[j] = float64(section.Metrics[j][i])
				}
				next := NewAbelian(int(section.Count[i]), metrics)
				if existing, ok := block[section.Parent+suffix]; ok {
					existing.Sum(next)
				} else {
					block[section.Parent+suffix] = next
				}
			}
		}
		if len(block) != len(v1) {
			t.Fatalf("round %d: %d block keys, %d v1 keys", round, len(block), len(v1))
		}
		for key, want := range v1 {
			got, ok := block[key]
			if !ok || got.Count() != want.Count() {
				t.Fatalf("round %d key %q: block %v, v1 %v", round, key, got, want)
			}
			for j := 2; j <= 4; j++ {
				// v1 truncates to 1e-6; a float32 keeps 24 significant bits,
				// and a self-key may sum the rounding of several items.
				tolerance := 2/float64(SetsMetricScale) + math.Abs(want.Metric(j))*float64(3)/(1<<23)
				if j == 2 {
					tolerance = 1 + math.Abs(want.Metric(j))/(1<<22)
				}
				if diff := math.Abs(got.Metric(j) - want.Metric(j)); diff > tolerance {
					t.Fatalf("round %d key %q metric %d: block %v, v1 %v", round, key, j, got.Metric(j), want.Metric(j))
				}
			}
		}
	}
}

func TestGetSetsBlockServesTheV1Read(t *testing.T) {
	n := newNodeOn(t, 64)
	for i, location := range []string{"aaa", "aab", "abz", "b01"} {
		item := &Item{Collection: "demo", Location: location, Id: fmt.Sprint("row", i), Metrics: []float64{0, 0, float64(i + 1), 0.5, 0.25}}
		if err := n.New(item, "@", nil); err != nil {
			t.Fatal(err)
		}
	}
	locations := []string{"@", "a"}
	for _, options := range []*ReadOptions{nil, {Mode: ReadFresh}} {
		var v1Body []byte
		var err error
		if options == nil {
			v1Body, err = n.GetSets("demo", locations, SetsPrecision, SetWireProperties(), true, nil, false, false)
		} else {
			v1Body, err = n.GetSetsReadContext(context.Background(), "demo", locations, SetsPrecision, SetWireProperties(), false, *options)
		}
		if err != nil {
			t.Fatal(err)
		}
		v1, err := DecodeSetsBinary(v1Body, SetsPropertyCount)
		if err != nil {
			t.Fatal(err)
		}
		body, err := n.GetSetsBlockContext(context.Background(), "demo", locations, true, nil, false, options, SetsBlockF32)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := DecodeSetsBlock(body)
		if err != nil {
			t.Fatal(err)
		}
		sums := map[string]*Abelian{}
		for _, section := range decoded.Sections {
			for i, suffix := range section.Suffixes {
				next := NewAbelian(int(section.Count[i]), []float64{0, 0, float64(section.Metrics[2][i]), float64(section.Metrics[3][i]), float64(section.Metrics[4][i])})
				if sum, ok := sums[section.Parent+suffix]; ok {
					sum.Sum(next)
				} else {
					sums[section.Parent+suffix] = next
				}
			}
		}
		got := map[string]string{}
		for key, value := range sums {
			got[key] = fmt.Sprint(value.Count(), value.Metric(2), value.Metric(3), value.Metric(4))
		}
		want := map[string]string{}
		for key, value := range v1 {
			want[key] = fmt.Sprint(value.Count(), value.Metric(2), value.Metric(3), value.Metric(4))
		}
		if fmt.Sprint(got) != fmt.Sprint(want) || len(want) == 0 {
			t.Fatalf("options %v: block read %v, v1 read %v", options, got, want)
		}
	}
	if body, err := n.GetSetsBlockContext(context.Background(), "demo", []string{"aa", "!"}, true, nil, true, nil, SetsBlockF32); err == nil || body != nil {
		t.Fatalf("failed member presented partial success: body=%d err=%v", len(body), err)
	}
	if _, err := n.GetSetsBlockContext(context.Background(), "demo", locations, true, nil, false, &ReadOptions{Mode: ReadCached}, SetsBlockF32); err == nil {
		t.Fatal("invalid read policy accepted")
	}
}

// The radix sort must give the order of the plain comparison, ties between
// keys of several words included.
func TestSetsBlockRadixSortMatchesComparison(t *testing.T) {
	random := rand.New(rand.NewSource(7))
	for round := 0; round < 64; round++ {
		rows := make([]setsBlockRow, random.Intn(3000))
		for i := range rows {
			row := &rows[i]
			row.location = int32(random.Intn(3))
			row.fallback = random.Intn(5) == 0
			row.chars = uint8(1 + random.Intn(SetsPrecision))
			k := setsBlockKeyWords(int(row.chars))
			for w := 0; w < k; w++ {
				// Few distinct values, so that runs of equal first words occur.
				row.words[w] = uint32(random.Intn(4)) << 30
			}
			row.order = uint64(row.location)<<39 | uint64(row.chars)<<32 | uint64(row.words[0])
			if row.fallback {
				row.order |= 1 << 38
			}
			row.count = i
		}
		want := slices.Clone(rows)
		slices.SortStableFunc(want, func(a, b setsBlockRow) int {
			if c := cmp.Compare(a.order, b.order); c != 0 {
				return c
			}
			return slices.Compare(a.words[1:], b.words[1:])
		})
		sortSetsBlockRows(rows)
		for i := range rows {
			if rows[i].order != want[i].order || rows[i].words != want[i].words {
				t.Fatalf("round %d row %d: got %x %x, want %x %x", round, i, rows[i].order, rows[i].words, want[i].order, want[i].words)
			}
		}
		seen := make([]bool, len(rows))
		for _, row := range rows {
			if seen[row.count] {
				t.Fatalf("round %d: row %d placed twice", round, row.count)
			}
			seen[row.count] = true
		}
	}
}

// With metrics=f64, folded rows are summed in float64 and written as they are.
func TestSetsBlockF64FoldsWithoutRounding(t *testing.T) {
	sets := map[string]*Set{"@": setsFrom(map[string]*Abelian{
		"ab:1": NewAbelian(1, []float64{0.1, 1 << 40}),
		"ab:2": NewAbelian(1, []float64{0.2, 1}),
	})}
	body, err := EncodeSetsBlock(sets, []string{"@"}, SetsPrecision, nil, SetsBlockF64)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeSetsBlock(body)
	if err != nil {
		t.Fatal(err)
	}
	got := decoded.Sections[0].Metrics
	a, b := 0.1, 0.2 // float64 sum, not exact constant arithmetic
	if got[0][0] != a+b || got[1][0] != 1<<40+1 || decoded.Sections[0].Count[0] != 2 {
		t.Fatalf("folded metrics %v", got)
	}
	if binary.LittleEndian.Uint16(body[6:])&setsBlockFlagF64 == 0 {
		t.Fatal("f64 flag not set")
	}
}
