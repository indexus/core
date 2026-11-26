package main

import (
	"os"
	"strconv"
	"strings"
	"sync"
)

// hostCPUMeter includes the system and agents, not only the vnode processes.
// I/O wait and stolen CPU count as unavailable headroom. On non-Linux hosts
// without /proc/stat, placement keeps the existing vnode CPU measurement.
type hostCPUMeter struct {
	mu             sync.Mutex
	total, idle    uint64
	last           float64
	started, valid bool
}

func (m *hostCPUMeter) sample() (float64, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	raw, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, false
	}
	return m.observe(string(raw))
}

// observe is serialized by sample so concurrent requests cannot reverse the
// chronological order of two /proc/stat reads. Tests feed it serial fixtures.
func (m *hostCPUMeter) observe(raw string) (float64, bool) {
	line, _, _ := strings.Cut(raw, "\n")
	fields := strings.Fields(line)
	if len(fields) < 5 || fields[0] != "cpu" {
		return 0, false
	}
	var total, idle uint64
	// guest and guest_nice are already included in user and nice.
	for i := 1; i < len(fields) && i <= 8; i++ {
		v, err := strconv.ParseUint(fields[i], 10, 64)
		if err != nil {
			return 0, false
		}
		total += v
		if i == 4 {
			idle = v
		}
	}
	if !m.started || total < m.total || idle < m.idle {
		m.total, m.idle, m.started, m.valid = total, idle, true, false
		return 0, false
	}
	if total == m.total {
		return m.last, m.valid
	}
	delta, idleDelta := total-m.total, idle-m.idle
	m.total, m.idle = total, idle
	if idleDelta > delta {
		m.valid = false
		return 0, false
	}
	m.last, m.valid = 100*float64(delta-idleDelta)/float64(delta), true
	return m.last, true
}
