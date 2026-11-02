package indexus_test

import (
	"testing"

	"github.com/indexus/go-indexus-core/internal/testkit"
)

func skipLong(t testing.TB) {
	t.Helper()
	testkit.RequireLong(t)
}
