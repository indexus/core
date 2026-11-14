package p2p

import (
	"compress/gzip"
	"encoding/json"
	"errors"
	indexus "github.com/indexus/go-indexus-core/indexus"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
)

func (h *Handler) GetRecords(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if !h.requireClientScope(w, r, "read") {
		return
	}
	query := r.URL.Query()
	limit, err := strconv.Atoi(query.Get("limit"))
	if err != nil || limit < 1 || limit > indexus.MaxContentRecords {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid record budget"})
		return
	}

	rows, err := h.Service.GetRecordsContext(r.Context(), query.Get("collection"), query.Get("location"), limit)
	if err != nil {
		status := http.StatusServiceUnavailable
		if errors.Is(err, indexus.ErrQueryBudget) {
			status = http.StatusRequestEntityTooLarge
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	// The answer streams, gzipped (fastest level: payloads are most of it)
	// when the client accepts it.
	w.Header().Add("Vary", "Accept-Encoding")
	var out io.Writer = w
	if acceptsGzip(r.Header.Get("Accept-Encoding")) {
		zw := recordsGzipWriters.Get().(*gzip.Writer)
		zw.Reset(w)
		defer func() {
			if err := zw.Close(); err != nil {
				slog.Warn("records response truncated", "err", err)
			}
			zw.Reset(io.Discard)
			recordsGzipWriters.Put(zw)
		}()
		w.Header().Set("Content-Encoding", "gzip")
		out = zw
	}
	if query.Get("format") == "binary" {
		w.Header().Set("Content-Type", indexus.RecordsContentType)
		if err := indexus.EncodeRecords(out, rows); err != nil {
			slog.Warn("records response truncated", "err", err)
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(out).Encode(map[string]any{"records": rows}); err != nil {
		slog.Warn("records response truncated", "err", err)
	}
}

var recordsGzipWriters = sync.Pool{New: func() any {
	w, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
	return w
}}
