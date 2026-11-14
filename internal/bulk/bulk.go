// Package bulk is the file format of a staged batch: records of one
// collection at or below one zone, sorted by key, for a node to install in
// one cut. A batch is a directory of three files (docs/storage/bulk.md):
//
//	manifest.json  collection, zone, counts, sums, sizes and SHA-256 of the others
//	rows.bin       blocks of up to 4096 rows, in columns, each with a CRC-32C
//	payload.bin    the payloads, one after the other, in row order
//
// Over HTTP the same three files travel as a tar stream, in that order.
package bulk

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
)

const (
	Format       = "ixbulk-1"
	ManifestFile = "manifest.json"
	RowsFile     = "rows.bin"
	PayloadFile  = "payload.bin"
	BlockRows    = 4096
	blockMagic   = "IXK1"
	// The routing alphabet: a location character sorts by its index here.
	alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

var rank = func() (t [256]int16) {
	for i := range t {
		t[i] = -1
	}
	for i := range len(alphabet) {
		t[alphabet[i]] = int16(i)
	}
	return t
}()

// Manifest describes a batch. Sums are over the rows in file order.
type Manifest struct {
	Format        string    `json:"format"`
	Collection    string    `json:"collection"`
	Zone          string    `json:"zone"`
	Records       int64     `json:"records"`
	Metrics       int       `json:"metrics"`
	Weight        float64   `json:"weight"`
	Sums          []float64 `json:"sums"`
	RowsBytes     int64     `json:"rows_bytes"`
	RowsSHA256    string    `json:"rows_sha256"`
	PayloadBytes  int64     `json:"payload_bytes"`
	PayloadSHA256 string    `json:"payload_sha256"`
}

// ID names a batch by its content: the same records for the same zone are
// the same batch, whoever sends them and however often.
func (m Manifest) ID() string {
	h := sha256.Sum256([]byte(Format + "\x00" + m.Collection + "\x00" + m.Zone + "\x00" + m.RowsSHA256 + "\x00" + m.PayloadSHA256))
	return hex.EncodeToString(h[:16])
}

// Row is one record. Weight 0 means 1.
type Row struct {
	Location, ID string
	Weight       float64
	Metrics      []float64
	Payload      []byte
}

// Compare orders keys as the store does: location by the routing alphabet,
// a zone before the zones below it, then the id as bytes.
func Compare(aLoc, aID, bLoc, bID string) int {
	if aLoc != bLoc {
		for i := 0; i < len(aLoc) && i < len(bLoc); i++ {
			if d := int(rank[aLoc[i]]) - int(rank[bLoc[i]]); d != 0 {
				return d
			}
		}
		return len(aLoc) - len(bLoc)
	}
	return bytes.Compare([]byte(aID), []byte(bID))
}

// SortRows puts rows in key order.
func SortRows(rows []Row) {
	slices.SortFunc(rows, func(a, b Row) int { return Compare(a.Location, a.ID, b.Location, b.ID) })
}

// Within reports whether a location is at or below a zone.
func Within(zone, location string) bool {
	return zone == "@" || zone == "" || len(location) >= len(zone) && location[:len(zone)] == zone
}

func validLocation(location string) bool {
	if location == "@" {
		return true
	}
	for i := range len(location) {
		if rank[location[i]] < 0 {
			return false
		}
	}
	return location != "" && len(location) <= 16
}

// Writer writes a batch directory. Rows must come in key order.
type Writer struct {
	dir           string
	m             Manifest
	rows, payload *os.File
	rw, pw        *bufio.Writer
	rh, ph        hash.Hash
	block         []Row // location and id; the rest is in sizes and metrics
	sizes         []int
	metrics       []float64
	lastLoc       string
	lastID        string
}

func Create(dir, collection, zone string, metrics int) (*Writer, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	w := &Writer{dir: dir, m: Manifest{Format: Format, Collection: collection, Zone: zone, Metrics: metrics, Sums: make([]float64, metrics)}, rh: sha256.New(), ph: sha256.New()}
	var err error
	if w.rows, err = os.Create(filepath.Join(dir, RowsFile)); err != nil {
		return nil, err
	}
	if w.payload, err = os.Create(filepath.Join(dir, PayloadFile)); err != nil {
		w.rows.Close()
		return nil, err
	}
	w.rw, w.pw = bufio.NewWriterSize(io.MultiWriter(w.rows, w.rh), 1<<20), bufio.NewWriterSize(io.MultiWriter(w.payload, w.ph), 1<<20)
	return w, nil
}

func (w *Writer) Add(r Row) error {
	if len(r.Metrics) != w.m.Metrics || !validLocation(r.Location) || !Within(w.m.Zone, r.Location) || r.ID == "" || len(r.ID) > 255 {
		return fmt.Errorf("bulk: row %s/%s does not fit the batch", r.Location, r.ID)
	}
	if w.m.Records > 0 && Compare(w.lastLoc, w.lastID, r.Location, r.ID) >= 0 {
		return fmt.Errorf("bulk: row %s/%s is not after %s/%s", r.Location, r.ID, w.lastLoc, w.lastID)
	}
	w.lastLoc, w.lastID = r.Location, r.ID
	if _, err := w.pw.Write(r.Payload); err != nil {
		return err
	}
	w.m.Records++
	w.m.Weight += weightOf(r.Weight)
	for i, v := range r.Metrics {
		w.m.Sums[i] += v
	}
	w.block = append(w.block, r)
	w.sizes = append(w.sizes, len(r.Payload))
	w.metrics = append(w.metrics, r.Metrics...)
	if len(w.block) == BlockRows {
		return w.flush()
	}
	return nil
}

func weightOf(w float64) float64 {
	if w == 0 {
		return 1
	}
	return w
}

func (w *Writer) flush() error {
	n, m := len(w.block), w.m.Metrics
	if n == 0 {
		return nil
	}
	body := make([]byte, 0, n*(6+8+8*m+24))
	for _, r := range w.block {
		body = append(body, byte(len(r.Location)))
	}
	for _, r := range w.block {
		body = append(body, byte(len(r.ID)))
	}
	for _, size := range w.sizes {
		body = binary.LittleEndian.AppendUint32(body, uint32(size))
	}
	for _, r := range w.block {
		body = binary.LittleEndian.AppendUint64(body, math.Float64bits(r.Weight))
	}
	for c := range m {
		for i := range n {
			body = binary.LittleEndian.AppendUint64(body, math.Float64bits(w.metrics[i*m+c]))
		}
	}
	for _, r := range w.block {
		body = append(body, r.Location...)
	}
	for _, r := range w.block {
		body = append(body, r.ID...)
	}
	head := append([]byte(blockMagic), make([]byte, 12)...)
	binary.LittleEndian.PutUint32(head[4:], uint32(n))
	binary.LittleEndian.PutUint32(head[8:], uint32(len(body)))
	binary.LittleEndian.PutUint32(head[12:], crc32.Checksum(body, crcTable))
	w.block, w.sizes, w.metrics = w.block[:0], w.sizes[:0], w.metrics[:0]
	if _, err := w.rw.Write(head); err != nil {
		return err
	}
	_, err := w.rw.Write(body)
	return err
}

// Close writes the last block and the manifest, and syncs the files.
func (w *Writer) Close() (Manifest, error) {
	err := errors.Join(w.flush(), w.rw.Flush(), w.pw.Flush(), w.rows.Sync(), w.payload.Sync())
	if err == nil {
		w.m.RowsBytes, _ = w.rows.Seek(0, io.SeekCurrent)
		w.m.PayloadBytes, _ = w.payload.Seek(0, io.SeekCurrent)
	}
	err = errors.Join(err, w.rows.Close(), w.payload.Close())
	if err != nil {
		return w.m, err
	}
	w.m.RowsSHA256, w.m.PayloadSHA256 = hex.EncodeToString(w.rh.Sum(nil)), hex.EncodeToString(w.ph.Sum(nil))
	raw, err := json.MarshalIndent(w.m, "", "  ")
	if err == nil {
		err = os.WriteFile(filepath.Join(w.dir, ManifestFile), append(raw, '\n'), 0o600)
	}
	return w.m, err
}

// ReadManifest reads and checks the manifest of a batch directory.
func ReadManifest(dir string) (Manifest, error) {
	raw, err := os.ReadFile(filepath.Join(dir, ManifestFile))
	if err != nil {
		return Manifest{}, err
	}
	return ParseManifest(raw)
}

func ParseManifest(raw []byte) (Manifest, error) {
	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return m, fmt.Errorf("bulk: manifest: %w", err)
	}
	if m.Format != Format || m.Collection == "" || m.Records < 0 || m.Metrics < 0 || m.Metrics > 255 || len(m.Sums) != m.Metrics || !validLocation(m.Zone) {
		return m, fmt.Errorf("bulk: not an %s manifest", Format)
	}
	return m, nil
}

// Reader reads the rows of a batch and checks it all: block CRCs, key
// order, the zone, then at the end the counts, sums, sizes and hashes. Next
// returns the error of any check; a batch is good only once Next has
// returned false with no error.
type Reader struct {
	m             Manifest
	rows, payload *countingHash
	block         []Row
	sizes         []int
	at            int
	read          int64
	weight        float64
	sums          []float64
	lastLoc       string
	lastID        string
	buf           []byte
}

type countingHash struct {
	r io.Reader
	h hash.Hash
	n int64
}

func (c *countingHash) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.h.Write(p[:n])
	c.n += int64(n)
	return n, err
}

func NewReader(m Manifest, rows, payload io.Reader) *Reader {
	return &Reader{
		m:       m,
		rows:    &countingHash{r: bufio.NewReaderSize(rows, 1<<20), h: sha256.New()},
		payload: &countingHash{r: bufio.NewReaderSize(payload, 1<<20), h: sha256.New()},
		sums:    make([]float64, m.Metrics),
	}
}

func (r *Reader) Manifest() Manifest { return r.m }

// Next returns the next row. Its payload is valid until the next call.
func (r *Reader) Next() (Row, bool, error) {
	if r.at == len(r.block) {
		more, err := r.load()
		if err != nil || !more {
			return Row{}, false, errors.Join(err, r.finish())
		}
	}
	row, size := r.block[r.at], r.sizes[r.at]
	r.at++
	if cap(r.buf) < size {
		r.buf = make([]byte, size)
	}
	row.Payload = r.buf[:size]
	if _, err := io.ReadFull(r.payload, row.Payload); err != nil {
		return Row{}, false, fmt.Errorf("bulk: payload file: %w", err)
	}
	if !validLocation(row.Location) || !Within(r.m.Zone, row.Location) || row.ID == "" {
		return Row{}, false, fmt.Errorf("bulk: row %s/%s is outside zone %s", row.Location, row.ID, r.m.Zone)
	}
	if r.read > 0 && Compare(r.lastLoc, r.lastID, row.Location, row.ID) >= 0 {
		return Row{}, false, fmt.Errorf("bulk: row %s/%s is not after %s/%s", row.Location, row.ID, r.lastLoc, r.lastID)
	}
	r.lastLoc, r.lastID = row.Location, row.ID
	r.read++
	r.weight += weightOf(row.Weight)
	for i, v := range row.Metrics {
		r.sums[i] += v
	}
	return row, true, nil
}

func (r *Reader) load() (bool, error) {
	var head [16]byte
	if _, err := io.ReadFull(r.rows, head[:]); err == io.EOF {
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("bulk: rows file: %w", err)
	}
	n, size := int(binary.LittleEndian.Uint32(head[4:])), int(binary.LittleEndian.Uint32(head[8:]))
	m := r.m.Metrics
	if string(head[:4]) != blockMagic || n == 0 || n > BlockRows || size < n*(14+8*m) || size > n*(14+8*m+16+255) {
		return false, fmt.Errorf("bulk: bad block header")
	}
	body := make([]byte, size)
	if _, err := io.ReadFull(r.rows, body); err != nil {
		return false, fmt.Errorf("bulk: rows file: %w", err)
	}
	if crc32.Checksum(body, crcTable) != binary.LittleEndian.Uint32(head[12:]) {
		return false, fmt.Errorf("bulk: block CRC mismatch")
	}
	locLen, idLen := body[:n], body[n:2*n]
	plen, weights := body[2*n:6*n], body[6*n:14*n]
	// Metrics are stored metric by metric; a row's are handed out together.
	rowMajor := make([]float64, n*m)
	for c := range m {
		for i := range n {
			rowMajor[i*m+c] = math.Float64frombits(binary.LittleEndian.Uint64(body[14*n+8*(c*n+i):]))
		}
	}
	text := body[14*n+8*n*m:]
	r.block, r.sizes, r.at = r.block[:0], r.sizes[:0], 0
	at := 0
	for i := range n {
		at += int(locLen[i])
	}
	locs, ids := text[:min(at, len(text))], text[min(at, len(text)):]
	l, d := 0, 0
	for i := range n {
		if l+int(locLen[i]) > len(locs) || d+int(idLen[i]) > len(ids) {
			return false, fmt.Errorf("bulk: block text too short")
		}
		row := Row{Location: string(locs[l : l+int(locLen[i])]), ID: string(ids[d : d+int(idLen[i])])}
		l, d = l+int(locLen[i]), d+int(idLen[i])
		row.Weight = math.Float64frombits(binary.LittleEndian.Uint64(weights[8*i:]))
		row.Metrics = rowMajor[i*m : (i+1)*m : (i+1)*m]
		r.block = append(r.block, row)
		r.sizes = append(r.sizes, int(binary.LittleEndian.Uint32(plen[4*i:])))
	}
	if d != len(ids) {
		return false, fmt.Errorf("bulk: block text too long")
	}
	return true, nil
}

// finish checks the whole batch against its manifest.
func (r *Reader) finish() error {
	if n, _ := io.Copy(io.Discard, r.payload); n > 0 {
		return fmt.Errorf("bulk: %d payload bytes after the last row", n)
	}
	switch {
	case r.read != r.m.Records:
		return fmt.Errorf("bulk: %d rows, manifest says %d", r.read, r.m.Records)
	case r.rows.n != r.m.RowsBytes || r.payload.n != r.m.PayloadBytes:
		return fmt.Errorf("bulk: file sizes differ from the manifest")
	case hex.EncodeToString(r.rows.h.Sum(nil)) != r.m.RowsSHA256 || hex.EncodeToString(r.payload.h.Sum(nil)) != r.m.PayloadSHA256:
		return fmt.Errorf("bulk: checksum mismatch")
	case !near(r.weight, r.m.Weight):
		return fmt.Errorf("bulk: weight %v, manifest says %v", r.weight, r.m.Weight)
	}
	for i, v := range r.sums {
		if !near(v, r.m.Sums[i]) {
			return fmt.Errorf("bulk: metric %d sums to %v, manifest says %v", i, v, r.m.Sums[i])
		}
	}
	return nil
}

// near allows float sums added in another order to differ in the last bits.
func near(a, b float64) bool {
	return a == b || math.Abs(a-b) <= 1e-9*max(math.Abs(a), math.Abs(b))
}

// OpenDir reads a batch directory. Close closes its files.
func OpenDir(dir string) (*Reader, io.Closer, error) {
	m, err := ReadManifest(dir)
	if err != nil {
		return nil, nil, err
	}
	rows, err := os.Open(filepath.Join(dir, RowsFile))
	if err != nil {
		return nil, nil, err
	}
	payload, err := os.Open(filepath.Join(dir, PayloadFile))
	if err != nil {
		rows.Close()
		return nil, nil, err
	}
	return NewReader(m, rows, payload), closers{rows, payload}, nil
}

type closers []io.Closer

func (c closers) Close() error {
	var err error
	for _, x := range c {
		err = errors.Join(err, x.Close())
	}
	return err
}
