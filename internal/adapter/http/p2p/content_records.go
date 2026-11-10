package p2p

import (
	"errors"
	indexus "github.com/indexus/go-indexus-core/indexus"
	"net/http"
	"strconv"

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
	query := r.URL.Query()
	limit, err := strconv.Atoi(query.Get("limit"))
	if err != nil || limit < 1 || limit > indexus.MaxContentRecords {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid record budget"})
		return
	}

	rows, err := h.Service.GetRecordsContext(r.Context(), query.Get("collection"), query.Get("location"), limit)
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
