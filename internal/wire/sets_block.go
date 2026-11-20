package wire

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"unsafe"

	"github.com/indexus/go-indexus-core/internal/tree"
)

// IXB2 layout constants; docs/protocol/wire-block.md is the contract.
const (
	SetsBlockContentType = "application/vnd.indexus.block"

	setsBlockHeaderBytes  = 16
	setsBlockSectionBytes = 8
	setsBlockRowsBytes    = 12
	setsBlockKindRows     = 1
	setsBlockKindRedirect = 2
	setsBlockKindColumns  = 3
	// setsBlockKindWideRows is a rows section of more than 255 metrics (an
	// embedding): its header has 4 more bytes and a u32 metric count.
	setsBlockKindWideRows  = 4
	setsBlockWideRowsBytes = 16
	// SetsBlockMaxMetrics is the widest section, the widest record of zonelog.
	SetsBlockMaxMetrics  = 4096
	setsBlockMaxKeyWords = 6
)

var setsBlockMagic = [4]byte{'I', 'X', 'B', '2'}

// SetsBlockMetrics is the width of the metric columns of an IXB2 body.
type SetsBlockMetrics uint8

const (
	// SetsBlockF32 is the default: metrics rounded once to float32.
	SetsBlockF32 SetsBlockMetrics = iota
	// SetsBlockF64 sends the float64 sums as they are (format=block&metrics=f64),
	// for collections whose sums must stay exact beyond 24 bits.
	SetsBlockF64
)

const (
	setsBlockFlagRedirects = 1 << 0
	setsBlockFlagF64       = 1 << 1
	setsBlockFlagColumns   = 1 << 2
	setsBlockFlagWide      = 1 << 3
)

// setsBlockIndex maps a routing character to its 6-bit value. A table keeps
// key packing off the linear Base.IndexOf scan while BASE64 stays the only
// alphabet.
var setsBlockIndex = func() (table [256]int8) {
	for i := range table {
		table[i] = -1
	}
	for i := 0; i < 64; i++ {
		table[tree.BASE64.CharAt(i)[0]] = int8(i)
	}
	return table
}()

// setsBlockRow is one item key projected under its requested parent. Metrics
// are copied out under the set lock into a shared arena, so encoding never
// reads an Abelian that a writer may be updating.
type setsBlockRow struct {
	// order packs location, fallback, chars and the first key word so that
	// the sort decides almost every pair with one comparison.
	order    uint64
	location int32
	fallback bool
	chars    uint8
	words    [setsBlockMaxKeyWords]uint32
	count    int
	metrics  int32
	width    int32
}

// setsBlockSection is a run of sorted rows sharing (location, parent, depth).
type setsBlockSection struct {
	parent string
	start  int
	end    int
	unique int
	width  int
	// pad is the zero bytes before the metrics column, which must start on
	// a multiple of its element size from the start of the body.
	pad   int
	bytes int
}

// wide sections (more than 255 metrics) travel as kind 4.
func (s setsBlockSection) wide() bool { return s.width > math.MaxUint8 }

func (s setsBlockSection) rowsBytes() int {
	if s.wide() {
		return setsBlockWideRowsBytes
	}
	return setsBlockRowsBytes
}

// EncodeSetsBlock builds the IXB2 /sets body: count and every metric as
// columns, plus the redirects; width says whether metrics travel as float32
// or float64.
func EncodeSetsBlock(sets map[string]*Set, locations []string, precision int, redirects []SetsRedirect, width SetsBlockMetrics) ([]byte, error) {
	return EncodeSetsBlockColumns(sets, locations, precision, redirects, width, nil)
}

// EncodeSetsBlockColumns is EncodeSetsBlock with only the metrics columns
// names, in that order (nil: every metric). The ids go first, in a columns
// section, so a client knows which metric each column is; counts and sums
// are those of the whole record.
func EncodeSetsBlockColumns(sets map[string]*Set, locations []string, precision int, redirects []SetsRedirect, width SetsBlockMetrics, columns []int) ([]byte, error) {
	if err := CheckSetsColumns(columns); err != nil {
		return nil, err
	}
	if precision < 1 || precision > SetsPrecision {
		return nil, fmt.Errorf("sets block: precision %d outside [1, %d]", precision, SetsPrecision)
	}
	if len(locations) > MaxReadLocations {
		return nil, fmt.Errorf("sets block: %d locations exceed %d", len(locations), MaxReadLocations)
	}
	capacity := 0
	for _, location := range locations {
		if set := sets[location]; set != nil {
			capacity += set.size()
		}
	}
	scratch := getSetsBlockScratch(capacity)
	defer putSetsBlockScratch(scratch)
	rows, metrics := scratch.rows, scratch.metrics
	var failure error
	for index, location := range locations {
		set, exist := sets[location]
		if !exist || set == nil {
			continue
		}
		parent := location
		if parent == tree.BASE64.Root() {
			parent = ""
		}
		if len(parent) > math.MaxUint8 {
			return nil, fmt.Errorf("sets block: parent %q too long", parent)
		}
		set.Traverse(func(key string, value *Abelian) {
			if idx := strings.IndexByte(key, ':'); idx >= 0 {
				key = key[:idx]
			}
			if len(key) > precision {
				key = key[:precision]
			}
			if key == "" || failure != nil {
				return
			}
			row := setsBlockRow{location: int32(index), count: value.Count()}
			suffix := key
			if strings.HasPrefix(key, parent) {
				suffix = key[len(parent):]
			} else {
				row.fallback = true
			}
			row.chars = uint8(len(suffix))
			if !packSetsBlockKey(&row.words, suffix) {
				failure = fmt.Errorf("sets block: key %q outside the routing alphabet", key)
				return
			}
			row.order = uint64(index)<<39 | uint64(row.chars)<<32 | uint64(row.words[0])
			if row.fallback {
				row.order |= 1 << 38
			}
			row.metrics = int32(len(metrics))
			if columns != nil {
				row.width = int32(len(columns))
				for _, c := range columns {
					metrics = append(metrics, value.Metric(c))
				}
			} else {
				row.width = int32(len(value.metrics))
				for j := range value.metrics {
					metrics = append(metrics, value.Metric(j))
				}
			}
			rows = append(rows, row)
		})
		if failure != nil {
			return nil, failure
		}
	}
	// Keep what append grew for the next body.
	scratch.rows, scratch.metrics = rows[:0], metrics[:0]
	scratch.keys = sortSetsBlockRows(rows, scratch.keys)

	// Size every section first so the body is allocated exactly once.
	var sections []setsBlockSection
	size := setsBlockHeaderBytes
	if columns != nil {
		size += setsBlockSectionBytes + 4 + pad4(2*len(columns))
	}
	for start := 0; start < len(rows); {
		head := rows[start]
		section := setsBlockSection{start: start}
		if !head.fallback {
			section.parent = locations[head.location]
			if section.parent == tree.BASE64.Root() {
				section.parent = ""
			}
		}
		end := start
		for end < len(rows) && sameSetsBlockSection(head, rows[end]) {
			if end == start || rows[end].words != rows[end-1].words {
				section.unique++
			}
			section.width = max(section.width, int(rows[end].width))
			end++
		}
		if section.width > SetsBlockMaxMetrics {
			return nil, fmt.Errorf("sets block: %d metrics exceed one section", section.width)
		}
		section.end = end
		words := setsBlockKeyWords(int(head.chars))
		offset := size
		size += setsBlockSectionBytes + section.rowsBytes() + pad4(len(section.parent))
		size += 4 * section.unique * (words + 1)
		if width == SetsBlockF64 && section.width > 0 {
			section.pad = pad8(size) - size
			size += section.pad + 8*section.unique*section.width
		} else {
			size += 4 * section.unique * section.width
		}
		section.bytes = size - offset
		sections = append(sections, section)
		start = end
	}
	sectionCount := len(sections)
	if columns != nil {
		sectionCount++
	}
	if len(redirects) > 0 {
		sectionCount++
		size += setsBlockSectionBytes + 4
		for _, r := range redirects {
			size += pad4(8 + len(r.Location) + len(r.Name) + len(r.IP))
		}
	}

	out := make([]byte, setsBlockHeaderBytes, size)
	copy(out, setsBlockMagic[:])
	binary.LittleEndian.PutUint16(out[4:], setsBlockHeaderBytes)
	var flags uint16
	if len(redirects) > 0 {
		flags |= setsBlockFlagRedirects
	}
	if width == SetsBlockF64 {
		flags |= setsBlockFlagF64
	}
	if columns != nil {
		flags |= setsBlockFlagColumns
	}
	for _, section := range sections {
		if section.wide() {
			flags |= setsBlockFlagWide
		}
	}
	binary.LittleEndian.PutUint16(out[6:], flags)
	binary.LittleEndian.PutUint32(out[8:], uint32(sectionCount))
	if columns != nil {
		out = binary.LittleEndian.AppendUint32(out, uint32(setsBlockSectionBytes+4+pad4(2*len(columns))))
		out = binary.LittleEndian.AppendUint16(out, setsBlockKindColumns)
		out = binary.LittleEndian.AppendUint16(out, 0)
		out = binary.LittleEndian.AppendUint32(out, uint32(len(columns)))
		for _, c := range columns {
			out = binary.LittleEndian.AppendUint16(out, uint16(c))
		}
		for len(out)%4 != 0 {
			out = append(out, 0)
		}
	}
	for _, section := range sections {
		out = appendSetsBlockRows(out, section, rows, metrics, width)
	}
	if len(redirects) > 0 {
		out = appendSetsBlockRedirects(out, redirects)
	}
	return out, nil
}

func appendSetsBlockRows(out []byte, section setsBlockSection, rows []setsBlockRow, metrics []float64, width SetsBlockMetrics) []byte {
	chars := int(rows[section.start].chars)
	words := setsBlockKeyWords(chars)
	n := section.unique
	out = binary.LittleEndian.AppendUint32(out, uint32(section.bytes))
	if section.wide() {
		out = binary.LittleEndian.AppendUint16(out, setsBlockKindWideRows)
		out = binary.LittleEndian.AppendUint16(out, 0)
		out = binary.LittleEndian.AppendUint32(out, uint32(n))
		out = append(out, byte(len(section.parent)), byte(chars), byte(words), 0)
		out = binary.LittleEndian.AppendUint32(out, 0)
		out = binary.LittleEndian.AppendUint32(out, uint32(section.width))
	} else {
		out = binary.LittleEndian.AppendUint16(out, setsBlockKindRows)
		out = binary.LittleEndian.AppendUint16(out, 0)
		out = binary.LittleEndian.AppendUint32(out, uint32(n))
		out = append(out, byte(len(section.parent)), byte(chars), byte(words), byte(section.width))
		out = binary.LittleEndian.AppendUint32(out, 0)
	}
	out = appendPadded(out, section.parent)

	// Each run of equal keys becomes one row: counts and metrics are summed in
	// float64 and rounded to float32 once, as for a key that never collided,
	// or written as they are in float64. Padding bytes stay as make zeroed them.
	keys := len(out)
	counts := keys + 4*n*words
	columns := counts + 4*n + section.pad
	out = out[:columns+metricBytes(width)*n*section.width]
	row := 0
	for i := section.start; i < section.end; row++ {
		run := i + 1
		for run < section.end && rows[run].words == rows[i].words {
			run++
		}
		for w := 0; w < words; w++ {
			binary.LittleEndian.PutUint32(out[keys+4*(row*words+w):], rows[i].words[w])
		}
		count := 0
		for k := i; k < run; k++ {
			count += rows[k].count
		}
		binary.LittleEndian.PutUint32(out[counts+4*row:], uint32(count))
		for j := 0; j < section.width; j++ {
			sum := 0.0
			for k := i; k < run; k++ {
				if j < int(rows[k].width) {
					sum += metrics[int(rows[k].metrics)+j]
				}
			}
			if width == SetsBlockF64 {
				binary.LittleEndian.PutUint64(out[columns+8*(j*n+row):], math.Float64bits(sum))
			} else {
				binary.LittleEndian.PutUint32(out[columns+4*(j*n+row):], math.Float32bits(float32(sum)))
			}
		}
		i = run
	}
	return out
}

func appendSetsBlockRedirects(out []byte, redirects []SetsRedirect) []byte {
	bytes := setsBlockSectionBytes + 4
	for _, r := range redirects {
		bytes += pad4(8 + len(r.Location) + len(r.Name) + len(r.IP))
	}
	out = binary.LittleEndian.AppendUint32(out, uint32(bytes))
	out = binary.LittleEndian.AppendUint16(out, setsBlockKindRedirect)
	out = binary.LittleEndian.AppendUint16(out, 0)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(redirects)))
	for _, r := range redirects {
		start := len(out)
		out = binary.LittleEndian.AppendUint16(out, uint16(len(r.Location)))
		out = binary.LittleEndian.AppendUint16(out, uint16(len(r.Name)))
		out = binary.LittleEndian.AppendUint16(out, uint16(len(r.IP)))
		out = binary.LittleEndian.AppendUint16(out, uint16(r.Port))
		out = append(out, r.Location...)
		out = append(out, r.Name...)
		out = append(out, r.IP...)
		for (len(out)-start)%4 != 0 {
			out = append(out, 0)
		}
	}
	return out
}

// packSetsBlockKey writes the suffix as 6-bit routing indices, MSB-first.
func packSetsBlockKey(words *[setsBlockMaxKeyWords]uint32, suffix string) bool {
	var buffer uint64
	var bits uint
	w := 0
	for i := 0; i < len(suffix); i++ {
		value := setsBlockIndex[suffix[i]]
		if value < 0 {
			return false
		}
		buffer = buffer<<6 | uint64(value)
		bits += 6
		if bits >= 32 {
			bits -= 32
			words[w] = uint32(buffer >> bits)
			buffer &= 1<<bits - 1
			w++
		}
	}
	if bits > 0 {
		words[w] = uint32(buffer << (32 - bits))
	}
	return true
}

// setsBlockSortKey is a row's order and its position before sorting. Moving
// 16 bytes per pass instead of the whole row is what makes radix pay off.
type setsBlockSortKey struct {
	order uint64
	index uint32
}

// sortSetsBlockRows sorts rows by (order, words[1:]), the order of the
// contract. order holds the section and the first key word, so an LSD radix
// on it decides every row with k = 1; the bytes that are equal for all rows
// (high location bits, unused chars) cost no pass. Ties left by keys of two
// words or more are rare and short, and are settled by comparison.
func sortSetsBlockRows(rows []setsBlockRow, keys []setsBlockSortKey) []setsBlockSortKey {
	n := len(rows)
	if n < 2 {
		return keys
	}
	if cap(keys) < 2*n {
		keys = make([]setsBlockSortKey, 2*n)
	}
	keys = keys[:2*n]
	from, to := keys[:n], keys[n:]
	var histogram [8][256]uint32
	for i := range rows {
		order := rows[i].order
		from[i] = setsBlockSortKey{order: order, index: uint32(i)}
		for digit := range 8 {
			histogram[digit][byte(order>>(8*digit))]++
		}
	}
	for digit := range 8 {
		counts := &histogram[digit]
		if counts[byte(from[0].order>>(8*digit))] == uint32(n) {
			continue
		}
		var offsets [256]uint32
		sum := uint32(0)
		for b, c := range counts {
			offsets[b] = sum
			sum += c
		}
		for _, key := range from {
			b := byte(key.order >> (8 * digit))
			to[offsets[b]] = key
			offsets[b]++
		}
		from, to = to, from
	}
	for start := 0; start < n; {
		end := start + 1
		for end < n && from[end].order == from[start].order {
			end++
		}
		if end-start > 1 && rows[from[start].index].chars > 32/6 {
			slices.SortFunc(from[start:end], func(a, b setsBlockSortKey) int {
				return slices.Compare(rows[a.index].words[1:], rows[b.index].words[1:])
			})
		}
		start = end
	}
	// Apply the permutation in place, one cycle at a time: from[i].index is
	// the row that belongs at i, and a visited slot is marked with n.
	done := uint32(n)
	for i := range from {
		if from[i].index == done || from[i].index == uint32(i) {
			continue
		}
		row := rows[i]
		j := i
		for {
			source := from[j].index
			from[j].index = done
			if source == uint32(i) {
				rows[j] = row
				break
			}
			rows[j] = rows[source]
			j = int(source)
		}
	}
	return keys
}

// setsBlockScratch is the working memory of one encode — rows, the metrics
// arena and the sort keys, about five times the body — kept between bodies
// so a read allocates its output only.
type setsBlockScratch struct {
	rows    []setsBlockRow
	metrics []float64
	keys    []setsBlockSortKey
}

// setsBlockScratchMaxPooled bounds what an idle scratch may keep, so one huge
// read does not pin its memory for the life of the process.
const setsBlockScratchMaxPooled = 32 << 20

var setsBlockScratches sync.Pool

func getSetsBlockScratch(capacity int) *setsBlockScratch {
	s, _ := setsBlockScratches.Get().(*setsBlockScratch)
	if s == nil {
		s = &setsBlockScratch{}
	}
	if cap(s.rows) < capacity {
		s.rows = make([]setsBlockRow, 0, capacity)
	}
	if cap(s.metrics) < capacity*SetsPropertyCount {
		s.metrics = make([]float64, 0, capacity*SetsPropertyCount)
	}
	return s
}

func putSetsBlockScratch(s *setsBlockScratch) {
	bytes := cap(s.rows)*int(unsafe.Sizeof(setsBlockRow{})) + 8*cap(s.metrics) + int(unsafe.Sizeof(setsBlockSortKey{}))*cap(s.keys)
	if bytes > setsBlockScratchMaxPooled {
		return
	}
	s.rows, s.metrics, s.keys = s.rows[:0], s.metrics[:0], s.keys[:0]
	setsBlockScratches.Put(s)
}

func sameSetsBlockSection(a, b setsBlockRow) bool {
	return a.order>>32 == b.order>>32
}

func setsBlockKeyWords(chars int) int {
	return (6*chars + 31) / 32
}

func pad4(n int) int {
	return (n + 3) &^ 3
}

func pad8(n int) int {
	return (n + 7) &^ 7
}

func metricBytes(width SetsBlockMetrics) int {
	if width == SetsBlockF64 {
		return 8
	}
	return 4
}

func appendPadded(out []byte, s string) []byte {
	out = append(out, s...)
	for i := len(s); i%4 != 0; i++ {
		out = append(out, 0)
	}
	return out
}

// CheckSetsColumns accepts nil (every metric) or 1 to SetsBlockMaxMetrics
// distinct metric positions.
func CheckSetsColumns(columns []int) error {
	if columns == nil {
		return nil
	}
	if len(columns) == 0 || len(columns) > SetsBlockMaxMetrics {
		return fmt.Errorf("sets block: %d columns, want 1 to %d", len(columns), SetsBlockMaxMetrics)
	}
	seen := map[int]bool{}
	for _, c := range columns {
		if c < 0 || c >= math.MaxUint16 || seen[c] {
			return fmt.Errorf("sets block: column %d out of range or repeated", c)
		}
		seen[c] = true
	}
	return nil
}
