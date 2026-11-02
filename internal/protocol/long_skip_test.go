package protocol

import (
	"testing"

	"github.com/indexus/go-indexus-core/internal/testkit"
)

func skipLong(t testing.TB) {
	t.Helper()
	testkit.RequireLong(t)
}

func mustDecode(t *testing.T, name string) []byte {
	t.Helper()
	raw, err := DecodeVnodeID(name)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
