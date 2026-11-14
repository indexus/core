// Command prep makes, checks and compares batches of records for the bulk
// path of a node (docs/ingest/pipeline.md).
//
//	prep ndjson [-split 2] [-zones 0:4] [-part-mb 64] in.ndjson out-dir
//	prep cat dir                       NDJSON in key order on stdout
//	prep verify [-tol 1e-9] dir        hashes, CRCs, key order, zone sums
//	prep compare [-tol 1e-9] dir-a dir-b
package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/indexus/go-indexus-core/internal/prep"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	var err error
	switch os.Args[1] {
	case "ndjson":
		err = fromNDJSON(os.Args[2:])
	case "cat":
		err = cat(os.Args[2:], os.Stdout)
	case "verify":
		err = verify(os.Args[2:])
	case "compare":
		err = compare(os.Args[2:])
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "prep:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: prep ndjson|cat|verify|compare ... (see the package comment)")
	os.Exit(2)
}

// record is one line of today's NDJSON (`localdata -write`).
type record struct {
	Collection string
	Location   string
	ID         string
	Weight     *float64 `json:",omitempty"`
	Metrics    []float64
	Payload    json.RawMessage // kept as the node keeps it: the JSON value
}

func parseDepths(s string) ([2]int, error) {
	if s == "" || s == "none" {
		return [2]int{0, -1}, nil
	}
	a, b, ok := strings.Cut(s, ":")
	lo, err1 := strconv.Atoi(a)
	hi, err2 := strconv.Atoi(b)
	if !ok || err1 != nil || err2 != nil || lo < 0 || hi > 16 {
		return [2]int{}, fmt.Errorf("zones %q: want lo:hi", s)
	}
	return [2]int{lo, hi}, nil
}

// fromNDJSON sorts the records of one collection in memory (an arena for
// ids and payloads, an index sorted by key) and writes them as a batch.
func fromNDJSON(args []string) error {
	fs := flag.NewFlagSet("ndjson", flag.ExitOnError)
	split := fs.Int("split", 2, "parts end only at zones of this depth")
	zones := fs.String("zones", "", "depths of zones.ixp, lo:hi, or none (default: 0 to the shallowest record depth - 1)")
	partMB := fs.Int("part-mb", 64, "part size before a cut")
	fs.Parse(args)
	if fs.NArg() != 2 {
		usage()
	}
	in, out := fs.Arg(0), fs.Arg(1)
	start := time.Now()
	f, err := os.Open(in)
	if err != nil {
		return err
	}
	defer f.Close()
	type item struct {
		head          prep.Head
		id            string
		weight        float64
		metrics       []float64
		payAt, payEnd int
	}
	var items []item
	var arena []byte
	collection, m, minDepth := "", -1, 16
	scan := bufio.NewScanner(f)
	scan.Buffer(make([]byte, 1<<20), 64<<20)
	for line := 1; scan.Scan(); line++ {
		var r record
		if err := json.Unmarshal(scan.Bytes(), &r); err != nil {
			return fmt.Errorf("%s:%d: %w", in, line, err)
		}
		if collection == "" {
			collection, m = r.Collection, len(r.Metrics)
		}
		if r.Collection != collection || len(r.Metrics) != m {
			return fmt.Errorf("%s:%d: one collection and one metric count per batch", in, line)
		}
		h, err := prep.MakeHead(r.Location)
		if err != nil {
			return fmt.Errorf("%s:%d: %w", in, line, err)
		}
		w := 1.0
		if r.Weight != nil {
			w = *r.Weight
		}
		minDepth = min(minDepth, h.Depth())
		items = append(items, item{h, r.ID, w, r.Metrics, len(arena), len(arena) + len(r.Payload)})
		arena = append(arena, r.Payload...)
	}
	if err := scan.Err(); err != nil {
		return err
	}
	read := time.Since(start)
	sort.Slice(items, func(i, j int) bool {
		a, b := items[i], items[j]
		if a.head != b.head {
			return string(a.head[:]) < string(b.head[:])
		}
		return a.id < b.id
	})
	sorted := time.Since(start)
	zd, err := parseDepths(*zones)
	if err != nil {
		return err
	}
	if *zones == "" {
		zd = [2]int{0, minDepth - 1}
	}
	sum, err := fileSHA(in)
	if err != nil {
		return err
	}
	abs, _ := filepath.Abs(in)
	enc := ""
	if len(arena) > 0 {
		enc = "json"
	}
	b, err := prep.NewBatch(out, prep.Options{Collection: collection, Metrics: m, Payloads: len(arena) > 0, PayloadEncoding: enc, SplitDepth: *split,
		PartBytes: uint64(*partMB) << 20, ZoneDepths: zd,
		Inputs: prep.Inputs{Tool: "prep ndjson 1", Sources: map[string]string{filepath.Base(abs): sum},
			Options: map[string]string{"split": strconv.Itoa(*split), "zones": fmt.Sprint(zd), "part-mb": strconv.Itoa(*partMB)}}})
	if err != nil {
		return err
	}
	for _, it := range items {
		if err := b.Add(prep.Row{Head: it.head, ID: []byte(it.id), Weight: it.weight, Metrics: it.metrics, Payload: arena[it.payAt:it.payEnd]}); err != nil {
			return err
		}
	}
	man, err := b.Close()
	if err != nil {
		return err
	}
	total := time.Since(start)
	fmt.Fprintf(os.Stderr, "prep ndjson: %d records, %d parts, %.1f MB payload; read %.2fs, sort %.2fs, write %.2fs (%.0f records/s)\n",
		man.Records, len(man.Parts), float64(man.PayloadBytes)/1e6, read.Seconds(), (sorted - read).Seconds(), (total - sorted).Seconds(),
		float64(man.Records)/total.Seconds())
	return nil
}

func fileSHA(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

func cat(args []string, w io.Writer) error {
	if len(args) != 1 {
		usage()
	}
	m, err := prep.ReadManifest(args[0])
	if err != nil {
		return err
	}
	bw := bufio.NewWriterSize(w, 1<<20)
	defer bw.Flush()
	return prep.Each(args[0], m, func(r prep.Row) error {
		line := struct {
			Collection string
			Location   string
			ID         string
			Weight     *float64 `json:",omitempty"`
			Metrics    []float64
			Payload    json.RawMessage `json:",omitempty"`
		}{m.Collection, r.Head.Location(), string(r.ID), nil, r.Metrics, jsonPayload(m.PayloadEncoding, r.Payload)}
		if r.Weight != 1 {
			line.Weight = &r.Weight
		}
		raw, err := json.Marshal(line)
		if err != nil {
			return err
		}
		bw.Write(raw)
		return bw.WriteByte('\n')
	})
}

// jsonPayload is the payload as a JSON value: as stored when the batch
// says "json", base64 in a string when it is binary.
func jsonPayload(enc string, p []byte) json.RawMessage {
	if len(p) == 0 {
		return nil
	}
	if enc == "json" {
		return json.RawMessage(p)
	}
	raw, _ := json.Marshal(p)
	return raw
}

// payloadBytes is the payload as bytes: a JSON string of base64 is decoded,
// so that batches of either encoding compare.
func payloadBytes(enc string, p []byte) []byte {
	if enc == "json" && len(p) > 0 && p[0] == '"' {
		var b []byte
		if json.Unmarshal(p, &b) == nil {
			return b
		}
	}
	return p
}

func verify(args []string) error {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	tol := fs.Float64("tol", 1e-9, "relative tolerance of zone sums")
	fs.Parse(args)
	if fs.NArg() != 1 {
		usage()
	}
	start := time.Now()
	m, worst, err := prep.Verify(fs.Arg(0), *tol)
	if err != nil {
		return err
	}
	zones := uint64(0)
	if m.Zones != nil {
		zones = m.Zones.Records
	}
	fmt.Printf("ok: %s, %d records in %d parts, %d zones (largest relative difference %.2g), %.2fs\n",
		m.Collection, m.Records, len(m.Parts), zones, worst, time.Since(start).Seconds())
	return nil
}

// compare joins two batches by key and reports what differs: keys on one
// side only, metrics past the tolerance, payloads.
func compare(args []string) error {
	fs := flag.NewFlagSet("compare", flag.ExitOnError)
	tol := fs.Float64("tol", 1e-9, "relative tolerance of metrics")
	abs := fs.Float64("abs", 0, "absolute tolerance of metrics: a difference under it is equal whatever the relative one")
	show := fs.Int("show", 5, "differences printed")
	fs.Parse(args)
	if fs.NArg() != 2 {
		usage()
	}
	next := func(dir string) (func() (prep.Row, bool), func() error, error) {
		m, err := prep.ReadManifest(dir)
		if err != nil {
			return nil, nil, err
		}
		enc := m.PayloadEncoding
		ch := make(chan prep.Row, 1024)
		done := make(chan error, 1)
		go func() {
			done <- prep.Each(dir, m, func(r prep.Row) error {
				r.ID = append([]byte(nil), r.ID...)
				r.Metrics = append([]float64(nil), r.Metrics...)
				r.Payload = append([]byte(nil), payloadBytes(enc, r.Payload)...)
				ch <- r
				return nil
			})
			close(ch)
		}()
		return func() (prep.Row, bool) { r, ok := <-ch; return r, ok }, func() error { return <-done }, nil
	}
	na, waitA, err := next(fs.Arg(0))
	if err != nil {
		return err
	}
	nb, waitB, err := next(fs.Arg(1))
	if err != nil {
		return err
	}
	var same, onlyA, onlyB, metricDiff, payloadDiff, payloadBytesDiff, payloadBytes int
	var worst, worstAbs float64
	shown := 0
	say := func(format string, a ...any) {
		if shown < *show {
			fmt.Printf(format+"\n", a...)
			shown++
		}
	}
	a, okA := na()
	b, okB := nb()
	for okA || okB {
		c := 0
		switch {
		case !okA:
			c = 1
		case !okB:
			c = -1
		default:
			c = strings.Compare(string(a.Head[:])+"\x00"+string(a.ID), string(b.Head[:])+"\x00"+string(b.ID))
		}
		if c < 0 {
			onlyA++
			say("only in a: %s/%s", a.Head.Location(), a.ID)
			a, okA = na()
			continue
		}
		if c > 0 {
			onlyB++
			say("only in b: %s/%s", b.Head.Location(), b.ID)
			b, okB = nb()
			continue
		}
		bad := len(a.Metrics) != len(b.Metrics) || a.Weight != b.Weight
		for j := 0; !bad && j < len(a.Metrics); j++ {
			x, y := a.Metrics[j], b.Metrics[j]
			if x == y {
				continue
			}
			d := math.Abs(x-y) / math.Max(math.Abs(x), math.Abs(y))
			worst = math.Max(worst, d)
			worstAbs = math.Max(worstAbs, math.Abs(x-y))
			if d > *tol && math.Abs(x-y) > *abs {
				bad = true
				say("metrics differ at %s/%s, column %d: %v and %v", a.Head.Location(), a.ID, j, x, y)
			}
		}
		if bad {
			metricDiff++
		}
		payloadBytes += len(a.Payload)
		if string(a.Payload) != string(b.Payload) {
			payloadDiff++
			if len(a.Payload) != len(b.Payload) {
				payloadBytesDiff += max(len(a.Payload), len(b.Payload))
				say("payload sizes differ at %s/%s: %d and %d", a.Head.Location(), a.ID, len(a.Payload), len(b.Payload))
			} else {
				for i := range a.Payload {
					if a.Payload[i] != b.Payload[i] {
						payloadBytesDiff++
					}
				}
			}
		}
		if !bad {
			same++
		}
		a, okA = na()
		b, okB = nb()
	}
	if err := waitA(); err != nil {
		return err
	}
	if err := waitB(); err != nil {
		return err
	}
	fmt.Printf("records: %d equal in keys and metrics (largest difference %.2g relative, %.2g absolute), %d past %.0g relative and %.0g absolute, %d only in a, %d only in b\n",
		same, worst, worstAbs, metricDiff, *tol, *abs, onlyA, onlyB)
	fmt.Printf("payloads: %d records differ, %d of %d bytes differ\n", payloadDiff, payloadBytesDiff, payloadBytes)
	if onlyA+onlyB+metricDiff > 0 {
		return fmt.Errorf("batches differ")
	}
	return nil
}
