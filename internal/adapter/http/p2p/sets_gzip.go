package p2p

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
)

// setsGzipMinBytes keeps small answers as they are: under about one packet
// gzip saves no round trip and still costs a writer reset and a header.
const setsGzipMinBytes = 1400

// setsGzipMaxPooled bounds what a pooled buffer may keep between requests, so
// one huge read does not pin its memory for the life of the process.
const setsGzipMaxPooled = 4 << 20

// setsGzipLevel 2 is the fastest level of the full matcher. Level 1
// (BestSpeed) uses a cheaper matcher that misses most repeats in the float32
// columns: on 10 000 IXB2 rows it leaves 124 kB where level 2 leaves 85 kB,
// for about 1 ms more per answer; levels 3 and up gain under 0.1 %.
const setsGzipLevel = 2

var setsGzipWriters = sync.Pool{New: func() any {
	w, _ := gzip.NewWriterLevel(io.Discard, setsGzipLevel)
	return w
}}

var setsGzipBuffers = sync.Pool{New: func() any { return new(bytes.Buffer) }}

// writeSetsBody sends a /sets body, gzipped when the client accepts it and
// the body is worth it. The body is compressed whole so the answer keeps a
// Content-Length: the SDK reads it as the bytes the link carried.
func writeSetsBody(w http.ResponseWriter, r *http.Request, body []byte) error {
	w.Header().Add("Vary", "Accept-Encoding")
	if len(body) < setsGzipMinBytes || !acceptsGzip(r.Header.Get("Accept-Encoding")) {
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		_, err := w.Write(body)
		return err
	}
	buffer := setsGzipBuffers.Get().(*bytes.Buffer)
	buffer.Reset()
	defer func() {
		if buffer.Cap() <= setsGzipMaxPooled {
			setsGzipBuffers.Put(buffer)
		}
	}()
	zw := setsGzipWriters.Get().(*gzip.Writer)
	zw.Reset(buffer)
	_, err := zw.Write(body)
	if err == nil {
		err = zw.Close()
	}
	zw.Reset(io.Discard)
	setsGzipWriters.Put(zw)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Encoding", "gzip")
	w.Header().Set("Content-Length", strconv.Itoa(buffer.Len()))
	_, err = w.Write(buffer.Bytes())
	return err
}

// acceptsGzip reads an Accept-Encoding value (RFC 9110 §12.5.3): gzip, or
// "*", listed without q=0.
func acceptsGzip(header string) bool {
	for _, part := range strings.Split(header, ",") {
		name, params, _ := strings.Cut(part, ";")
		name = strings.ToLower(strings.TrimSpace(name))
		if name != "gzip" && name != "x-gzip" && name != "*" {
			continue
		}
		q := strings.ReplaceAll(strings.ToLower(params), " ", "")
		if q == "q=0" || strings.HasPrefix(q, "q=0.") && strings.Trim(q[4:], "0") == "" {
			continue
		}
		return true
	}
	return false
}
