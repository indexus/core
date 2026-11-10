package indexus

import (
	"encoding/binary"
	"fmt"
	"math/bits"
	"strings"
)

// appendPackedInts appends one column from interleaved rows to the wire buffer.
func appendPackedInts(result []byte, values []int, stride, bitsPerValue int) []byte {
	var buffer uint64
	var bufferBits uint

	for i := 0; i < len(values); i += stride {
		value := values[i]
		buffer = (buffer << bitsPerValue) | uint64(value)
		bufferBits += uint(bitsPerValue)

		for bufferBits >= 8 {
			byteValue := byte(buffer >> (bufferBits - 8))
			result = append(result, byteValue)
			bufferBits -= 8
			buffer &= (1 << bufferBits) - 1 // Mask remaining bits
		}
	}

	if bufferBits > 0 {
		result = append(result, byte(buffer<<(8-bufferBits)))
	}

	return result
}

// EncodeSets builds the /sets binary from an arbitrary location→Set map
// (local ownership, LRU path-fill, or both). Missing locations are skipped.
func EncodeSets(sets map[string]*Set, locations []string, precision int, properties []func(*Abelian) int) ([]byte, error) {
	if precision < 1 {
		return nil, nil
	}

	type t struct {
		size    int
		bits    []int
		values  []int // Interleaved properties share one allocation/growth sequence.
		content []byte
	}

	data := make([]t, precision)

	for _, location := range locations {
		set, exist := sets[location]
		if !exist || set == nil {
			continue
		}

		set.Traverse(func(key string, value *Abelian) {
			if idx := strings.IndexByte(key, ':'); idx >= 0 {
				key = key[:idx]
			}
			if len(key) > precision {
				key = key[:precision]
			}
			if key == "" {
				return
			}

			row := &data[len(key)-1]
			if row.bits == nil {
				row.bits = make([]int, len(properties))
			}
			row.size++
			row.content = append(row.content, key...)
			// Grow interleaved rows geometrically rather than reallocating each column.
			if needed := len(row.values) + len(properties); needed > cap(row.values) {
				values := make([]int, len(row.values), max(needed, 2*cap(row.values)))
				copy(values, row.values)
				row.values = values
			}

			for idx, property := range properties {
				p := property(value)
				row.values = append(row.values, p)
				if p > row.bits[idx] {
					row.bits[idx] = p
				}
			}
		})
	}

	// Allocate the wire buffer once, including each packed column.
	size := 0
	for _, row := range data {
		if row.size == 0 {
			continue
		}
		size += 5 + len(properties) + len(row.content)
		for _, maximum := range row.bits {
			size += (row.size*bits.Len(uint(maximum)) + 7) / 8
		}
	}
	if size == 0 {
		return nil, nil
	}
	result := make([]byte, 0, size)
	for i, row := range data {
		if row.size == 0 {
			continue
		}
		result = append(result, byte(i))
		result = binary.BigEndian.AppendUint32(result, uint32(row.size))
		for _, maximum := range row.bits {
			result = append(result, byte(bits.Len(uint(maximum))))
		}
		result = append(result, row.content...)
		for j, maximum := range row.bits {
			result = appendPackedInts(result, row.values[j:], len(properties), bits.Len(uint(maximum)))
		}
	}

	return result, nil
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

// EncodeSetsEnvelope wraps an EncodeSets body with redirect records.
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
// EncodeSets body. ok=false when the buffer is not an envelope (raw body).
func DecodeSetsEnvelope(buf []byte) (redirects []SetsRedirect, body []byte, ok bool, err error) {
	if !IsSetsEnvelope(buf) {
		return nil, buf, false, nil
	}
	if len(buf) < 8 {
		return nil, nil, false, fmt.Errorf("sets envelope: truncated header")
	}

	// Every redirect needs three length fields and a port, even if strings are empty.
	count := uint64(binary.BigEndian.Uint32(buf[4:8]))
	if count > uint64(len(buf)-8)/8 {
		return nil, nil, false, fmt.Errorf("sets envelope: truncated redirects")
	}
	n := int(count)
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
// propertyCount must match the encoder (p2p GetSets uses 4). Metrics are
// reconstructed with the same column layout: count, m2, m3*1e6, m4*1e6.
func DecodeSetsBinary(buf []byte, propertyCount int) (map[string]*Abelian, error) {
	if propertyCount < 1 {
		propertyCount = SetsPropertyCount
	}
	out := make(map[string]*Abelian)
	offset := 0
	for offset < len(buf) {
		if len(buf)-offset < 5 || propertyCount > len(buf)-offset-5 {
			return nil, fmt.Errorf("sets binary: truncated header")
		}
		depthIndex := int(buf[offset])
		offset++
		count := uint64(binary.BigEndian.Uint32(buf[offset : offset+4]))
		offset += 4
		bitCounts := buf[offset : offset+propertyCount]
		offset += propertyCount
		keyLen := depthIndex + 1
		if count > uint64(len(buf)-offset)/uint64(keyLen) {
			return nil, fmt.Errorf("sets binary: truncated keys")
		}
		size := int(count)
		keys := buf[offset : offset+size*keyLen]
		offset += len(keys)

		columns := make([][]int, propertyCount)
		for j := 0; j < propertyCount; j++ {
			values, consumed, err := decodePackedInts(buf, offset, size, int(bitCounts[j]))
			if err != nil {
				return nil, err
			}
			columns[j] = values
			offset += consumed
		}

		for i := 0; i < size; i++ {
			count := columns[0][i]
			metrics := make([]float64, 5)
			if propertyCount > 1 {
				metrics[2] = float64(columns[1][i])
			}
			if propertyCount > 2 {
				metrics[3] = float64(columns[2][i]) / SetsMetricScale
			}
			if propertyCount > 3 {
				metrics[4] = float64(columns[3][i]) / SetsMetricScale
			}
			key := string(keys[i*keyLen : (i+1)*keyLen])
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
	if bitsPerValue > bits.UintSize {
		return nil, 0, fmt.Errorf("sets binary: invalid column width")
	}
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
