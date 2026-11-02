package indexus

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"
)

type Set struct {
	unsplittable bool
	list         map[string]*Abelian
	// agg is the running sum of list entries; nil means empty.
	agg  *Abelian
	last time.Time
	mu   *sync.Mutex
}

func NewSet() *Set {
	return &Set{
		list: make(map[string]*Abelian),
		last: time.Now(),
		mu:   &sync.Mutex{},
	}
}

// NewSetFromAbelian builds the summary-only Set that mesh aggregate pulls use
// when no child list ships with the response. The aggregate goes straight to
// agg: every character of the alphabet is a legal location, so no reserved key
// can stand for "the total" without shadowing a real zone.
func NewSetFromAbelian(a *Abelian) *Set {
	s := NewSet()
	if a != nil {
		s.agg = a.Clone()
	}
	return s
}

func (s *Set) List() map[string]*Abelian {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.snapshot()
}

// MarshalJSON snapshots under the lock then encodes unlocked, so /set responses
// do not hold Set.mu across json.Marshal.
func (s *Set) MarshalJSON() ([]byte, error) {
	if s == nil {
		return []byte("null"), nil
	}
	s.mu.Lock()
	snap := s.snapshot()
	s.mu.Unlock()
	return json.Marshal(snap)
}

// snapshot copies the values, not just the map. Incr sums into the Abelian in
// place, so handing the stored pointers out and reading them after the lock is
// released lets a caller see a count from before an increment beside metrics
// from after it — a torn aggregate, on the path that answers reads.
// Callers hold s.mu.
func (s *Set) snapshot() map[string]*Abelian {
	out := make(map[string]*Abelian, len(s.list))
	for key, value := range s.list {
		if value == nil {
			out[key] = nil
			continue
		}
		out[key] = value.Clone()
	}
	return out
}

func (s *Set) Traverse(process func(string, *Abelian)) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for key, value := range s.list {
		process(key, value)
	}
}

func (s *Set) Get(value string) (*Abelian, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	abelian, ok := s.list[value]
	return abelian, ok
}

func (s *Set) Add(value string, abelian *Abelian, max int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.add(value, abelian, max)
}

func (s *Set) Put(value string, abelian *Abelian) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.put(value, abelian)
}

// IsSummaryPlaceholder reports a set carrying a total but no children — an
// /aggregates answer, which is a count, not a child list to serve.
func (s *Set) IsSummaryPlaceholder() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.list) == 0 && s.agg != nil
}

func (s *Set) Count() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.count()
}

func (s *Set) Abelian() *Abelian {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.abelian()
}

func (s *Set) Incr(value string, abelian *Abelian) *Abelian {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.incr(value, abelian)
}

func (s *Set) Decr(value string, abelian *Abelian) *Abelian {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.decr(value, abelian)
}

func (s *Set) Delete(value string) (*Abelian, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.delete(value)
}

func (s *Set) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.last = time.Now()
}

func (s *Set) Expired(expiration time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return time.Since(s.last) > expiration
}

// Shrink splits oversized leaf sets. Optional leaves[0] is an entry→setKey
// index updated as leaves migrate (nil is fine for standalone use).
// addAndSplit holds one lock for insertion and a useful split. An atomic
// location stays marked unsplittable until a deeper location arrives.
func (s *Set) addAndSplit(entry string, value *Abelian, base Encoder, sets map[string]*Set, key string, max int, leaves map[string]string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.addAndSplitLocked(entry, value, base, sets, key, max, leaves)
}

func (s *Set) addAndSplitLocked(entry string, value *Abelian, base Encoder, sets map[string]*Set, key string, max int, leaves map[string]string) {
	location, _, _ := strings.Cut(entry, ":")
	precision := len(key)
	if key == base.Root() {
		precision = 0
	}
	if location != key && len(location) > precision {
		s.unsplittable = false
	}
	if leaves != nil {
		leaves[entry] = key
	}
	if s.add(entry, value, max) && !s.unsplittable {
		s.unsplittable = s.shrink(base, sets, key, max, leaves) == 0
	}
}

func (s *Set) Shrink(base Encoder, sets map[string]*Set, key string, max int, leaves ...map[string]string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var leafIdx map[string]string
	if len(leaves) > 0 {
		leafIdx = leaves[0]
	}
	s.shrink(base, sets, key, max, leafIdx)
}

func (s *Set) addToAgg(abelian *Abelian) {
	if abelian == nil {
		return
	}
	if s.agg == nil {
		s.agg = abelian.Clone()
		return
	}
	s.agg.Sum(abelian)
}

func (s *Set) subFromAgg(abelian *Abelian) {
	if abelian == nil || s.agg == nil {
		return
	}
	s.agg.Substract(abelian)
}

func (s *Set) add(value string, abelian *Abelian, max int) bool {
	if old, ok := s.list[value]; ok {
		s.subFromAgg(old)
	}
	s.list[value] = abelian
	s.addToAgg(abelian)
	return len(s.list) > max
}

func (s *Set) put(value string, abelian *Abelian) {
	if old, ok := s.list[value]; ok {
		s.subFromAgg(old)
	}
	s.list[value] = abelian
	s.addToAgg(abelian)
}

func (s *Set) count() int {
	if s.agg == nil {
		return 0
	}
	return s.agg.Count()
}

func (s *Set) abelian() *Abelian {
	if s.agg == nil {
		return NewAbelian(0, nil)
	}
	return s.agg.Clone()
}

// abelianScan recomputes from scratch (used after bulk list replacement).
func (s *Set) abelianScan() *Abelian {
	var count int
	var metrics []float64

	for _, elm := range s.list {
		count += elm.Count()

		// Entries do not all carry the same metrics: a counter raised by incr
		// starts with none, while an item arrives with its own. Sizing the
		// total on whichever entry the map hands over first drops the rest of
		// a wider one — or walks off the end of a narrower one.
		values := elm.Metrics()
		if len(values) > len(metrics) {
			widened := make([]float64, len(values))
			copy(widened, metrics)
			metrics = widened
		}
		for idx, value := range values {
			metrics[idx] += value
		}
	}

	return NewAbelian(count, metrics)
}

func (s *Set) incr(value string, delta *Abelian) *Abelian {
	if _, ok := s.list[value]; !ok {
		s.list[value] = NewAbelian(0, nil)
	}
	s.list[value].Sum(delta)
	s.addToAgg(delta)
	return s.list[value]
}

func (s *Set) decr(value string, delta *Abelian) *Abelian {
	if _, ok := s.list[value]; !ok {
		s.list[value] = NewAbelian(0, nil)
	}
	s.list[value].Substract(delta)
	s.subFromAgg(delta)
	return s.list[value]
}

func (s *Set) delete(value string) (*Abelian, bool) {
	abelian, ok := s.list[value]
	if !ok {
		return nil, false
	}
	s.subFromAgg(abelian)
	delete(s.list, value)
	return abelian, true
}

func (s *Set) shrink(base Encoder, sets map[string]*Set, key string, max int, leaves map[string]string) int {
	type tmp struct {
		key     string
		abelian *Abelian
	}
	list := make(map[string]*Abelian)
	exist := make(map[string]tmp)
	moved := make(map[string]any)

	precision := len(key)
	if key == base.Root() {
		precision = 0
	}

	for current, abelian := range s.list {
		// Drop corrupt self-aggregates (set location used as a child key).
		if current == key {
			continue
		}

		if abelian.Count() > 1 {
			list[current] = abelian
			continue
		}

		// Entries are "location:id"; only the location part is splittable.
		location := current
		if idx := strings.IndexByte(current, ':'); idx >= 0 {
			location = current[:idx]
		}

		// A leaf already at this set's own location cannot split further. Root
		// shrinks with precision=0, so without this the child of "@" is "@"
		// itself: endless recursion plus a self-key aggregate that later
		// crashes Collection.traverse / Snapshot.
		child := ""
		if location != key && len(location) > precision {
			child = location[:precision+1]
		}
		if child == "" || child == key {
			list[current] = abelian
			if leaves != nil {
				leaves[current] = key
			}
			continue
		}

		if set, ok := sets[child]; ok {
			set.addAndSplitLocked(current, abelian, base, sets, child, max, leaves)
			moved[child] = nil
		} else if first, ok := exist[child]; ok {
			set := NewSet()
			set.add(first.key, first.abelian, max)
			overflow := set.add(current, abelian, max)
			if leaves != nil {
				leaves[first.key] = child
				leaves[current] = child
			}
			sets[child] = set
			moved[child] = nil
			delete(exist, child)
			if overflow {
				set.unsplittable = set.shrink(base, sets, child, max, leaves) == 0
			}
		} else {
			exist[child] = tmp{
				key:     current,
				abelian: abelian,
			}
		}
	}

	for _, elm := range exist {
		list[elm.key] = elm.abelian
		if leaves != nil && elm.abelian.Count() == 1 {
			leaves[elm.key] = key
		}
	}

	// Last word: an aggregate copied above would otherwise be stale.
	for child := range moved {
		list[child] = sets[child].abelian()
	}

	s.list = list
	if len(list) == 0 {
		s.agg = nil
	} else {
		s.agg = s.abelianScan()
	}
	return len(moved)
}

// Sets envelope magic: opt-in wrapper around EncodeSets that carries
// per-location owner redirects for client-managed (deep=false) navigation.
var setsEnvelopeMagic = [4]byte{'I', 'X', 'S', '1'}

// SetsRedirect names the peer a client should ask next for Location.
type SetsRedirect struct {
	Location string
	Name     string
	IP       string
	Port     int
}

// EncodeSetsEnvelope wraps a legacy EncodeSets body with redirect records.
// Clients that do not send envelope=1 never see this framing.
func EncodeSetsEnvelope(body []byte, redirects []SetsRedirect) []byte {
	n := len(redirects)
	// magic(4) + count(4) + redirects + body
	size := 8 + len(body)
	for _, r := range redirects {
		size += 2 + len(r.Location) + 2 + len(r.Name) + 2 + len(r.IP) + 2
	}
	out := make([]byte, 0, size)
	out = append(out, setsEnvelopeMagic[:]...)
	var countBuf [4]byte
	binary.BigEndian.PutUint32(countBuf[:], uint32(n))
	out = append(out, countBuf[:]...)
	for _, r := range redirects {
		out = appendLengthPrefixed(out, r.Location)
		out = appendLengthPrefixed(out, r.Name)
		out = appendLengthPrefixed(out, r.IP)
		var portBuf [2]byte
		binary.BigEndian.PutUint16(portBuf[:], uint16(r.Port))
		out = append(out, portBuf[:]...)
	}
	out = append(out, body...)
	return out
}

// DecodeSetsEnvelope splits an IXS1 payload into redirects and the inner
// EncodeSets body. ok=false when the buffer is not an envelope (legacy raw).
func DecodeSetsEnvelope(buf []byte) (redirects []SetsRedirect, body []byte, ok bool, err error) {
	if len(buf) < 8 || buf[0] != setsEnvelopeMagic[0] || buf[1] != setsEnvelopeMagic[1] ||
		buf[2] != setsEnvelopeMagic[2] || buf[3] != setsEnvelopeMagic[3] {
		return nil, buf, false, nil
	}
	n := int(binary.BigEndian.Uint32(buf[4:8]))
	offset := 8
	redirects = make([]SetsRedirect, 0, n)
	for i := 0; i < n; i++ {
		var loc, name, ip string
		loc, offset, err = readLengthPrefixed(buf, offset)
		if err != nil {
			return nil, nil, false, err
		}
		name, offset, err = readLengthPrefixed(buf, offset)
		if err != nil {
			return nil, nil, false, err
		}
		ip, offset, err = readLengthPrefixed(buf, offset)
		if err != nil {
			return nil, nil, false, err
		}
		if offset+2 > len(buf) {
			return nil, nil, false, fmt.Errorf("sets envelope: truncated port")
		}
		port := int(binary.BigEndian.Uint16(buf[offset : offset+2]))
		offset += 2
		redirects = append(redirects, SetsRedirect{
			Location: loc,
			Name:     name,
			IP:       ip,
			Port:     port,
		})
	}
	return redirects, buf[offset:], true, nil
}

// IsSetsEnvelope reports whether buf starts with the IXS1 magic.
func IsSetsEnvelope(buf []byte) bool {
	return len(buf) >= 4 &&
		buf[0] == setsEnvelopeMagic[0] &&
		buf[1] == setsEnvelopeMagic[1] &&
		buf[2] == setsEnvelopeMagic[2] &&
		buf[3] == setsEnvelopeMagic[3]
}

func appendLengthPrefixed(dst []byte, s string) []byte {
	var lenBuf [2]byte
	binary.BigEndian.PutUint16(lenBuf[:], uint16(len(s)))
	dst = append(dst, lenBuf[:]...)
	return append(dst, s...)
}

func readLengthPrefixed(buf []byte, offset int) (string, int, error) {
	if offset+2 > len(buf) {
		return "", offset, fmt.Errorf("sets envelope: truncated length")
	}
	n := int(binary.BigEndian.Uint16(buf[offset : offset+2]))
	offset += 2
	if offset+n > len(buf) {
		return "", offset, fmt.Errorf("sets envelope: truncated string")
	}
	s := string(buf[offset : offset+n])
	return s, offset + n, nil
}

// DecodeSetsBinary rebuilds a flat key→Abelian map from an EncodeSets body.
// propertyCount must match the encoder (p2p GetMultiple uses 4). Metrics are
// reconstructed with the same column layout: count, m2, m3*1e6, m4*1e6.
func DecodeSetsBinary(buf []byte, propertyCount int) (map[string]*Abelian, error) {
	if propertyCount < 1 {
		propertyCount = 4
	}
	out := make(map[string]*Abelian)
	offset := 0
	for offset < len(buf) {
		if offset+1+4+propertyCount > len(buf) {
			return nil, fmt.Errorf("sets binary: truncated header")
		}
		depthIndex := int(buf[offset])
		offset++
		size := int(binary.BigEndian.Uint32(buf[offset : offset+4]))
		offset += 4
		bitCounts := make([]int, propertyCount)
		for j := 0; j < propertyCount; j++ {
			bitCounts[j] = int(buf[offset])
			offset++
		}
		keyLen := depthIndex + 1
		keysBytes := size * keyLen
		if offset+keysBytes > len(buf) {
			return nil, fmt.Errorf("sets binary: truncated keys")
		}
		keys := make([]string, size)
		for i := 0; i < size; i++ {
			start := offset + i*keyLen
			keys[i] = string(buf[start : start+keyLen])
		}
		offset += keysBytes

		columns := make([][]int, propertyCount)
		for j := 0; j < propertyCount; j++ {
			values, consumed, err := decodePackedInts(buf, offset, size, bitCounts[j])
			if err != nil {
				return nil, err
			}
			columns[j] = values
			offset += consumed
		}

		for i := 0; i < size; i++ {
			count := 0
			if len(columns[0]) > i {
				count = columns[0][i]
			}
			metrics := make([]float64, 5)
			if propertyCount > 1 && len(columns[1]) > i {
				metrics[2] = float64(columns[1][i])
			}
			if propertyCount > 2 && len(columns[2]) > i {
				metrics[3] = float64(columns[2][i]) / 1_000_000
			}
			if propertyCount > 3 && len(columns[3]) > i {
				metrics[4] = float64(columns[3][i]) / 1_000_000
			}
			key := keys[i]
			next := NewAbelian(count, metrics)
			if existing, ok := out[key]; ok {
				existing.Sum(next)
			} else {
				out[key] = next
			}
		}
	}
	return out, nil
}

func decodePackedInts(buf []byte, offset, count, bitsPerValue int) ([]int, int, error) {
	if bitsPerValue <= 0 {
		return make([]int, count), 0, nil
	}
	totalBits := count * bitsPerValue
	bytesConsumed := (totalBits + 7) / 8
	if offset+bytesConsumed > len(buf) {
		return nil, 0, fmt.Errorf("sets binary: truncated packed ints")
	}
	values := make([]int, count)
	bitPos := 0
	for i := 0; i < count; i++ {
		var v uint64
		for b := 0; b < bitsPerValue; b++ {
			byteIdx := offset + (bitPos >> 3)
			bitInByte := bitPos & 7
			bit := (buf[byteIdx] >> (7 - bitInByte)) & 1
			v = (v << 1) | uint64(bit)
			bitPos++
		}
		values[i] = int(v)
	}
	return values, bytesConsumed, nil
}
