package p2p

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	indexus "github.com/indexus/go-indexus-core/indexus"
)

type budgetRecordsService struct {
	countingService
}

func (s *budgetRecordsService) GetRecordsContext(context.Context, string, string, int) ([]indexus.Item, error) {
	return nil, fmt.Errorf("inventory: %w", indexus.ErrQueryBudget)
}

func TestGetRecordsMapsQueryBudgetThroughFacade(t *testing.T) {
	h := &Handler{Service: &budgetRecordsService{}}
	recorder := httptest.NewRecorder()
	h.GetRecords(recorder, httptest.NewRequest(http.MethodGet, "/records?collection=demo&location=@&limit=10", nil))
	if recorder.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status=%d", recorder.Code)
	}
}
