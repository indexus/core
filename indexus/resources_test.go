package indexus

import (
	"slices"
	"testing"
)

func TestDefaultHeapLimitReservesProcessHeadroom(t *testing.T) {
	for _, tc := range []struct {
		host uint64
		want int64
	}{
		{0, 1536 << 20},
		{1 << 30, 768 << 20},
		{2 << 30, 1536 << 20},
		{64 << 30, 1536 << 20},
	} {
		if got := defaultHeapLimit(tc.host); got != tc.want {
			t.Fatalf("host %d: got %d, want %d", tc.host, got, tc.want)
		}
	}
}

func TestMemoryBudgetFindsTheServiceCgroup(t *testing.T) {
	for _, tc := range []struct{ data, path string }{
		{"0::/system.slice/indexus-node.service", "/sys/fs/cgroup/system.slice/indexus-node.service/memory.max"},
		{"4:cpu,memory:/worker", "/sys/fs/cgroup/memory/worker/memory.limit_in_bytes"},
		{"0::/../../outside", "/sys/fs/cgroup/outside/memory.max"},
	} {
		if !slices.Contains(cgroupMemoryPaths(tc.data), tc.path) {
			t.Fatalf("cgroup %q: missing %s", tc.data, tc.path)
		}
	}
}
