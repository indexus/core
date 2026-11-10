package p2p

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	indexus "github.com/indexus/go-indexus-core/indexus"
	"github.com/indexus/go-indexus-core/internal/mesh"
)

func (h *Handler) GetRecords(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if !h.requireClientScope(w, r, "read") {
		return
	}
	limit, err := strconv.Atoi(r.URL.Query().Get("limit"))
	if err != nil || limit < 1 || limit > 10000 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid record budget"})
		return
	}
	reader, ok := h.Service.(interface {
		GetRecordsContext(context.Context, string, string, int) ([]indexus.Item, error)
	})
	if !ok {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"error": "content records unavailable"})
		return
	}
	rows, err := reader.GetRecordsContext(r.Context(), r.URL.Query().Get("collection"), r.URL.Query().Get("location"), limit)
	if err != nil {
		status := http.StatusServiceUnavailable
		if errors.Is(err, mesh.ErrQueryBudget) {
			status = http.StatusRequestEntityTooLarge
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"records": rows})
}
