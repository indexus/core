package mesh

import (
	"errors"
	"fmt"
	"testing"

	"github.com/indexus/go-indexus-core/internal/storage"
)

func TestHandoffOverClosesConflicts(t *testing.T) {
	t.Parallel()
	conflict := fmt.Errorf("capture: %w", storage.ErrConflict)
	for _, c := range []struct {
		err  error
		warm bool
		want bool
	}{{nil, false, true}, {nil, true, false}, {conflict, false, true}, {conflict, true, true}, {errors.New("timeout"), false, false}} {
		if got := handoffOver(c.err, c.warm); got != c.want {
			t.Errorf("handoffOver(%v, warm=%v) = %v, want %v", c.err, c.warm, got, c.want)
		}
	}
}
