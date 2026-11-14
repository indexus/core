package indexus

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math"
)

// RecordsContentType is /records?format=binary: IXRB, the records of a read
// with their payloads as bytes (docs/protocol/wire-block.md, IXRB). A binary
// payload goes as its bytes, not as the base64 of a JSON string.
const RecordsContentType = "application/vnd.indexus.records"

const recordsMagic = "IXRB"

const (
	recordBinary = 1 << iota // the payload is raw bytes, else JSON text
)

// EncodeRecords writes items as IXRB:
//
//	"IXRB" | u32 count | count × record
//	record: u16 len, location | u16 len, id | u8 flags | f64 weight |
//	        u8 n, n × f64 metrics | u32 len, payload
//
// little endian. It streams: nothing but one record is held.
func EncodeRecords(w io.Writer, items []Item) error {
	bw := bufio.NewWriterSize(w, 64<<10)
	var b []byte
	b = binary.LittleEndian.AppendUint32(append(b, recordsMagic...), uint32(len(items)))
	for _, it := range items {
		payload := []byte(it.Payload)
		flags := byte(0)
		if it.Binary {
			if err := json.Unmarshal(it.Payload, &payload); err != nil {
				return err
			}
			flags |= recordBinary
		}
		if len(it.Location) > math.MaxUint16 || len(it.Id) > math.MaxUint16 || len(it.Metrics) > math.MaxUint8 {
			return errors.New("records: a record too large for IXRB")
		}
		b = binary.LittleEndian.AppendUint16(b, uint16(len(it.Location)))
		b = append(b, it.Location...)
		b = binary.LittleEndian.AppendUint16(b, uint16(len(it.Id)))
		b = append(b, it.Id...)
		b = append(b, flags)
		b = binary.LittleEndian.AppendUint64(b, math.Float64bits(it.Weight))
		b = append(b, byte(len(it.Metrics)))
		for _, v := range it.Metrics {
			b = binary.LittleEndian.AppendUint64(b, math.Float64bits(v))
		}
		b = binary.LittleEndian.AppendUint32(b, uint32(len(payload)))
		if _, err := bw.Write(b); err != nil {
			return err
		}
		if _, err := bw.Write(payload); err != nil {
			return err
		}
		b = b[:0]
	}
	if len(b) > 0 {
		if _, err := bw.Write(b); err != nil {
			return err
		}
	}
	return bw.Flush()
}

// DecodeRecords reads an IXRB body. A binary payload comes back as its bytes
// in Payload, with Binary set: not JSON.
func DecodeRecords(collection string, buf []byte) ([]Item, error) {
	short := errors.New("records: truncated IXRB")
	if len(buf) < 8 || string(buf[:4]) != recordsMagic {
		return nil, errors.New("records: not IXRB")
	}
	n := int(binary.LittleEndian.Uint32(buf[4:]))
	at := 8
	take := func(k int) ([]byte, error) {
		if k < 0 || len(buf)-at < k {
			return nil, short
		}
		at += k
		return buf[at-k : at], nil
	}
	str := func() (string, error) {
		l, err := take(2)
		if err != nil {
			return "", err
		}
		s, err := take(int(binary.LittleEndian.Uint16(l)))
		return string(s), err
	}
	out := make([]Item, 0, min(n, len(buf)/16))
	for range n {
		it := Item{Collection: collection}
		var err error
		if it.Location, err = str(); err != nil {
			return nil, err
		}
		if it.Id, err = str(); err != nil {
			return nil, err
		}
		head, err := take(10)
		if err != nil {
			return nil, err
		}
		it.Binary = head[0]&recordBinary != 0
		it.Weight = math.Float64frombits(binary.LittleEndian.Uint64(head[1:]))
		metrics, err := take(8 * int(head[9]))
		if err != nil {
			return nil, err
		}
		for i := 0; i < len(metrics); i += 8 {
			it.Metrics = append(it.Metrics, math.Float64frombits(binary.LittleEndian.Uint64(metrics[i:])))
		}
		l, err := take(4)
		if err != nil {
			return nil, err
		}
		if it.Payload, err = take(int(binary.LittleEndian.Uint32(l))); err != nil {
			return nil, err
		}
		if len(it.Payload) == 0 {
			it.Payload = nil
		}
		out = append(out, it)
	}
	if at != len(buf) {
		return nil, errors.New("records: bytes after the last IXRB record")
	}
	return out, nil
}
