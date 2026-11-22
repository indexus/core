package autoscale

import (
	"bufio"
	"io"
	"log/slog"
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

type ResourceSample struct {
	HeapInuse    uint64  `json:"heap_inuse"`
	RSS          uint64  `json:"rss_bytes"`
	NonFileRSS   uint64  `json:"non_file_rss_bytes"`
	FileRSS      uint64  `json:"file_rss_bytes"`
	MemTotal     uint64  `json:"mem_total_bytes"`
	MemAvailable uint64  `json:"mem_available_bytes"`
	MemPct       float64 `json:"mem_pct"`
	DiskPath     string  `json:"disk_path,omitempty"`
	DiskFreePct  float64 `json:"disk_free_pct"`
	DiskOK       bool    `json:"disk_ok"`

	CPUPct float64 `json:"cpu_pct"`
	CPUOK  bool    `json:"cpu_ok"`
}

func SampleResources(diskPath string) ResourceSample {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	s := sampleMemory()
	s.HeapInuse, s.DiskPath, s.DiskFreePct, s.DiskOK = ms.HeapInuse, diskPath, 100, true
	if diskPath != "" {
		if free, ok := diskFreePct(diskPath); ok {
			s.DiskFreePct = free
			s.DiskOK = true
		} else {
			s.DiskOK = false
		}
	}
	s.CPUPct, s.CPUOK = cpu.sample()
	return s
}

type cpuMeter struct {
	mu   sync.Mutex
	at   time.Time
	used time.Duration
}

var cpu = &cpuMeter{}

func (m *cpuMeter) sample() (float64, bool) {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return 0, false
	}
	used := time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
	now := time.Now()

	m.mu.Lock()
	defer m.mu.Unlock()

	previousAt, previousUsed := m.at, m.used
	m.at, m.used = now, used
	if previousAt.IsZero() {
		return 0, false
	}
	elapsed := now.Sub(previousAt)
	cores := float64(runtime.NumCPU())
	if elapsed <= 0 || cores <= 0 {
		return 0, false
	}
	return 100 * float64(used-previousUsed) / (float64(elapsed) * cores), true
}

func CapHeapToHost() {
	if os.Getenv("GOMEMLIMIT") != "" {
		return
	}
	total := systemMemTotal()
	limit := defaultHeapLimit(total)
	debug.SetMemoryLimit(limit)
	slog.Info("heap capped to host memory", "limit_bytes", limit, "host_bytes", total)
}

// Leave headroom for mapped file pages, stacks, networking and OS page cache.
// On small hosts (<= 3 GiB) cap at 75% (up to 1.5 GiB); on larger hosts use
// 50% of host RAM so Go GC does not thrash under multi-million-item loads.
// GOMEMLIMIT remains an explicit override.
func defaultHeapLimit(total uint64) int64 {
	const fallback = int64(1536 << 20)
	if total == 0 {
		return fallback
	}
	if half := int64(total / 2); half > fallback {
		return half
	}
	return min(fallback, int64(total/4*3))
}

func MemoryUsedPct() float64 {
	return sampleMemory().MemPct
}

func sampleMemory() ResourceSample {
	process, host := readProcBytes("/proc/self/status"), readProcBytes("/proc/meminfo")
	return memoryPressure(process, host, constrainSystemMemory(host["MemTotal"]))
}

// File-backed mmap pages are reclaimable. Keep raw RSS observable, but use
// anonymous/shared memory and actual host pressure for admission and scaling.
func memoryPressure(process, host map[string]uint64, limit uint64) ResourceSample {
	s := ResourceSample{RSS: process["VmRSS"], FileRSS: process["RssFile"], MemTotal: limit, MemAvailable: host["MemAvailable"]}
	if anon, known := process["RssAnon"]; known {
		s.NonFileRSS = anon + process["RssShmem"]
	} else {
		s.NonFileRSS = s.RSS // Conservative if the kernel breakdown is unavailable.
	}
	if limit > 0 {
		s.MemPct = 100 * float64(s.NonFileRSS) / float64(limit)
	}
	if available, known := host["MemAvailable"]; known && host["MemTotal"] > 0 {
		total := host["MemTotal"]
		s.MemPct = max(s.MemPct, 100*float64(total-min(total, available))/float64(total))
	}
	return s
}

func readProcBytes(path string) map[string]uint64 {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	return parseProcBytes(f)
}

func parseProcBytes(r io.Reader) map[string]uint64 {
	values := map[string]uint64{}
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) != 3 || fields[2] != "kB" {
			continue
		}
		kb, err := strconv.ParseUint(fields[1], 10, 64)
		if err == nil {
			values[strings.TrimSuffix(fields[0], ":")] = kb * 1024
		}
	}
	return values
}

func systemMemTotal() uint64 {
	return constrainSystemMemory(readProcBytes("/proc/meminfo")["MemTotal"])
}

func diskFreePct(path string) (float64, bool) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, false
	}
	total := st.Blocks * uint64(st.Bsize)
	if total == 0 {
		return 0, false
	}
	free := st.Bavail * uint64(st.Bsize)
	return 100 * float64(free) / float64(total), true
}
