package p2p

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	indexus "github.com/indexus/go-indexus-core/indexus"
)

// setsGzipBody is one IXB2 or v1 answer for a zone of `rows` children with
// DVF-like metrics.
func setsGzipBody(tb testing.TB, rows int, block bool) []byte {
	tb.Helper()
	set := indexus.NewSet()
	for i := 0; i < rows; i++ {
		price := float64(150_000 + i*37%900_000)
		surface := float64(60 + i%140)
		set.Put(fmt.Sprintf("%06x", i), indexus.NewAbelian(1+i%5, []float64{price, surface, price / surface, 138 + float64(i%997)/1e4, 182 + float64(i%991)/1e4}))
	}
	sets := map[string]*indexus.Set{"@": set}
	var body []byte
	var err error
	if block {
		body, err = indexus.EncodeSetsBlock(sets, []string{"@"}, indexus.SetsPrecision, nil, indexus.SetsBlockF32)
	} else {
		body, err = indexus.EncodeSets(sets, []string{"@"}, indexus.SetsPrecision, indexus.SetWireProperties())
	}
	if err != nil {
		tb.Fatal(err)
	}
	return body
}

func TestSetsBodyIsGzippedWhenAcceptedAndLarge(t *testing.T) {
	large := setsGzipBody(t, 2000, true)
	small := setsGzipBody(t, 2, true)
	cases := []struct {
		name    string
		accept  string
		body    []byte
		gzipped bool
	}{
		{"large gzip", "gzip, deflate, br", large, true},
		{"large star", "*", large, true},
		{"large refused", "gzip;q=0, br", large, false},
		{"large none", "", large, false},
		{"small gzip", "gzip", small, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodGet, "/sets", nil)
			if c.accept != "" {
				request.Header.Set("Accept-Encoding", c.accept)
			}
			if err := writeSetsBody(recorder, request, c.body); err != nil {
				t.Fatal(err)
			}
			header := recorder.Header()
			if header.Get("Vary") != "Accept-Encoding" {
				t.Fatalf("Vary = %q", header.Get("Vary"))
			}
			wire := recorder.Body.Bytes()
			if header.Get("Content-Length") != strconv.Itoa(len(wire)) {
				t.Fatalf("Content-Length %s for %d bytes", header.Get("Content-Length"), len(wire))
			}
			got := wire
			if c.gzipped {
				if header.Get("Content-Encoding") != "gzip" || len(wire) >= len(c.body) {
					t.Fatalf("encoding %q, %d bytes for %d", header.Get("Content-Encoding"), len(wire), len(c.body))
				}
				reader, err := gzip.NewReader(bytes.NewReader(wire))
				if err != nil {
					t.Fatal(err)
				}
				if got, err = io.ReadAll(reader); err != nil {
					t.Fatal(err)
				}
			} else if header.Get("Content-Encoding") != "" {
				t.Fatalf("unexpected encoding %q", header.Get("Content-Encoding"))
			}
			if !bytes.Equal(got, c.body) {
				t.Fatal("body changed on the way")
			}
		})
	}
}

func TestAcceptsGzip(t *testing.T) {
	for header, want := range map[string]bool{
		"":                  false,
		"identity":          false,
		"gzip":              true,
		"GZIP":              true,
		"x-gzip":            true,
		"br, gzip;q=0.8":    true,
		"gzip;q=0":          false,
		"gzip; q=0.000":     false,
		"gzip;q=0.001":      true,
		"*;q=0, identity":   false,
		"deflate, br, zstd": false,
	} {
		if got := acceptsGzip(header); got != want {
			t.Errorf("acceptsGzip(%q) = %v", header, got)
		}
	}
}

// BenchmarkWriteSetsBody prices gzip per /sets answer of 10 000 rows: the
// difference between the identity and gzip lines is the CPU a node pays per
// request, and "wire" is what the link carries.
func BenchmarkWriteSetsBody(b *testing.B) {
	for _, format := range []string{"block", "v1"} {
		body := setsGzipBody(b, 10_000, format == "block")
		for _, accept := range []string{"identity", "gzip"} {
			b.Run(format+"/"+accept, func(b *testing.B) {
				request := httptest.NewRequest(http.MethodGet, "/sets", nil)
				request.Header.Set("Accept-Encoding", accept)
				var wire int
				b.SetBytes(int64(len(body)))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					recorder := httptest.NewRecorder()
					if err := writeSetsBody(recorder, request, body); err != nil {
						b.Fatal(err)
					}
					wire = recorder.Body.Len()
				}
				b.ReportMetric(float64(len(body)), "body")
				b.ReportMetric(float64(wire), "wire")
			})
		}
	}
}
