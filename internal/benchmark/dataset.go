// Package benchmark exercises the durable mesh with reproducible open-loop loads.
package benchmark

import (
	"bytes"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"os"
	"strconv"

	"github.com/indexus/go-indexus-core/internal/cluster"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

type Config struct {
	Profile      string
	Seed         int64
	Items        int
	Rates        []float64
	Nodes        int
	JoinAt       int // zero disables a mid-run join; otherwise index of scheduled arrival
	Capacity     int64
	Workers      int
	Writers      int
	Queue        int
	StorageMode  string
	BatchMS      float64
	DrainSeconds float64
	// PostLoadSeconds keeps the scaling policy and summary maintenance alive
	// without new writes before the final settle and audit. Zero preserves the
	// historical stop-at-load-end behavior. It does not enable cold execution.
	PostLoadSeconds float64
	// QuietSeconds is the minimum no-insert period after drain; maintenance continues.
	QuietSeconds  float64
	SampleSeconds float64
	// ProgressSeconds prints a live CLI preview based on public root aggregate
	// reads. Zero disables progress output.
	ProgressSeconds float64
	DensityCSV      string
	// Summaries drives the full indexus.Node write path, including derived
	// counters, instead of the bare mesh.Service. Machines groups vnodes on
	// simulated hosts (round robin); LatencyMS is the one-way delay injected on
	// every cross-machine exchange, clients included. UpdateSeconds is the
	// worker cadence for the summary repair path during load; zero disables it.
	Summaries bool
	Machines  int
	LatencyMS float64
	// MachineSlots bounds concurrent requests executing on one simulated
	// machine. MachineServiceMS is the minimum service time while a slot is
	// held. Zero leaves the corresponding resource unconstrained.
	MachineSlots     int
	MachineServiceMS float64
	UpdateSeconds    float64
	// Scaling: past ItemsPerVNode observed rows, the policy adds a vnode on the
	// machine with free slots (MaxVNodesPerMachine), opening a new machine up
	// to MaxMachines. MaxMachines=0 has no explicit machine ceiling.
	// ScaleSeconds is the policy cadence; zero disables it.
	// Delegation is the indexus per-set delegation threshold in summaries mode.
	ItemsPerVNode       int
	MaxVNodesPerMachine int
	MaxMachines         int
	// MaxAcquiring limits overlapping cell acquisitions in the benchmark provisioning policy; zero preserves unrestricted coverage.
	MaxAcquiring int
	ScaleSeconds float64
	Delegation   int
}

func (c Config) Validate() error {
	if c.Items < 1 || c.Items > 10000000 || c.Nodes < 1 || c.Nodes > 256 || c.Workers < 1 || c.Workers > 4096 || c.Writers < 1 || c.Writers > c.Workers || c.Queue < 1 || c.Capacity < 1 || c.JoinAt < 0 || c.JoinAt >= c.Items || c.DrainSeconds < .001 || c.DrainSeconds > 86400 || math.IsNaN(c.DrainSeconds) || math.IsInf(c.DrainSeconds, 0) || c.QuietSeconds < 0 || c.QuietSeconds > c.DrainSeconds || math.IsNaN(c.QuietSeconds) || math.IsInf(c.QuietSeconds, 0) || c.SampleSeconds < .001 || c.SampleSeconds > 3600 || math.IsNaN(c.SampleSeconds) || math.IsInf(c.SampleSeconds, 0) || c.ProgressSeconds < 0 || c.ProgressSeconds > 3600 || math.IsNaN(c.ProgressSeconds) || math.IsInf(c.ProgressSeconds, 0) {
		return fmt.Errorf("invalid benchmark bounds")
	}
	if c.PostLoadSeconds < 0 || c.PostLoadSeconds > 86400 || math.IsNaN(c.PostLoadSeconds) || math.IsInf(c.PostLoadSeconds, 0) {
		return fmt.Errorf("invalid post-load observation window")
	}
	if c.Machines < 0 || c.Machines > c.Nodes+1 || c.LatencyMS < 0 || c.LatencyMS > 1000 || math.IsNaN(c.LatencyMS) || math.IsInf(c.LatencyMS, 0) || c.MachineSlots < 0 || c.MachineSlots > 4096 || c.MachineServiceMS < 0 || c.MachineServiceMS > 1000 || math.IsNaN(c.MachineServiceMS) || math.IsInf(c.MachineServiceMS, 0) || c.UpdateSeconds < 0 || c.UpdateSeconds > 3600 || math.IsNaN(c.UpdateSeconds) || math.IsInf(c.UpdateSeconds, 0) {
		return fmt.Errorf("invalid machine, latency or update bounds")
	}
	if !c.Summaries && c.UpdateSeconds > 0 {
		return fmt.Errorf("the update cadence requires the summaries mode")
	}
	if c.MaxAcquiring < 0 || c.ItemsPerVNode < 0 || c.MaxVNodesPerMachine < 0 || c.MaxMachines < 0 || c.ScaleSeconds < 0 || c.ScaleSeconds > 3600 || math.IsNaN(c.ScaleSeconds) || c.Delegation < 0 {
		return fmt.Errorf("invalid scaling bounds")
	}
	if c.ScaleSeconds > 0 && (c.ItemsPerVNode < 1 || c.MaxVNodesPerMachine < 1 || (c.MaxMachines != 0 && c.MaxMachines < max(c.Machines, 1))) {
		return fmt.Errorf("scaling requires items-per-vnode, max-vnodes-per-machine and max-machines=0 or >= machines")
	}
	if c.Profile != "optimistic" && c.Profile != "normal" && c.Profile != "pessimistic" && c.Profile != "adversarial" {
		return fmt.Errorf("unknown profile %q", c.Profile)
	}
	if c.StorageMode != "durable" && c.StorageMode != "durable-batch" && c.StorageMode != "logical" && c.StorageMode != "logical-batch" {
		return fmt.Errorf("storage mode must be durable, durable-batch, logical or logical-batch")
	}
	if c.BatchMS < 0 || c.BatchMS > 1000 || math.IsNaN(c.BatchMS) || math.IsInf(c.BatchMS, 0) {
		return fmt.Errorf("batch delay must be finite and in [0,1000] ms")
	}
	if len(c.Rates) == 0 {
		return fmt.Errorf("at least one rate is required")
	}
	for _, r := range c.Rates {
		if r < .001 || r > 1000000 || math.IsNaN(r) || math.IsInf(r, 0) {
			return fmt.Errorf("rates must be finite and in [0.001, 1e6]")
		}
	}
	return nil
}

type Dataset struct {
	Version      int
	Profile      string
	Seed         int64
	SourceSHA256 string
	Records      []cluster.Record
}

func (d Dataset) Digest() string {
	b, _ := json.Marshal(d)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

type point struct{ lat, lon float64 }

func readDensity(path string) ([]point, string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, "", err
	}
	h := sha256.Sum256(raw)
	reader := csv.NewReader(bytes.NewReader(raw))
	header, err := reader.Read()
	if err != nil {
		return nil, "", err
	}
	lat, lon := -1, -1
	for i, s := range header {
		if s == "lat" {
			lat = i
		}
		if s == "lng" {
			lon = i
		}
	}
	if lat < 0 || lon < 0 {
		return nil, "", fmt.Errorf("density CSV requires lat,lng columns")
	}
	var out []point
	for line := 2; ; line++ {
		row, e := reader.Read()
		if e == io.EOF {
			break
		}
		if e != nil {
			return nil, "", e
		}
		a, e1 := strconv.ParseFloat(row[lat], 64)
		b, e2 := strconv.ParseFloat(row[lon], 64)
		if e1 != nil || e2 != nil || math.IsNaN(a) || math.IsNaN(b) || math.IsInf(a, 0) || math.IsInf(b, 0) || a < -90 || a > 90 || b < -180 || b > 180 {
			return nil, "", fmt.Errorf("invalid coordinate at line %d", line)
		}
		out = append(out, point{a, b})
	}
	if len(out) == 0 {
		return nil, "", fmt.Errorf("empty density CSV")
	}
	return out, hex.EncodeToString(h[:]), nil
}

// Geographic locations use a documented synthetic Morton encoding: longitude
// then latitude, 18 bits each, expressed in the protocol's six-bit alphabet.
// This is not a claim of byte compatibility with the dashboard GPS SDK.
func location(p point) string {
	// A location is the complete 96-bit ZoneID: 48 longitude bits interleaved
	// with 48 latitude bits. With 16 BASE64 characters MergeEncodings consumes
	// no collection suffix, so HOT has all 96 spatial bits available.
	const axisBits = 48
	const scale = uint64(1) << axisBits
	x := uint64(math.Min(float64(scale-1), math.Floor((p.lon+180)/360*float64(scale))))
	y := uint64(math.Min(float64(scale-1), math.Floor((p.lat+90)/180*float64(scale))))
	var id protocol.ID
	for sourceBit := axisBits - 1; sourceBit >= 0; sourceBit-- {
		target := uint8(2 * (axisBits - 1 - sourceBit))
		id = protocol.SetBit(id, target, uint8((x>>sourceBit)&1))
		id = protocol.SetBit(id, target+1, uint8((y>>sourceBit)&1))
	}
	return protocol.EncodeName(id)
}
func Generate(c Config) (Dataset, error) {
	if err := c.Validate(); err != nil {
		return Dataset{}, err
	}
	d := Dataset{Version: 2, Profile: c.Profile, Seed: c.Seed}
	rng := rand.New(rand.NewSource(c.Seed))
	var points []point
	if c.Profile == "pessimistic" {
		var err error
		points, d.SourceSHA256, err = readDensity(c.DensityCSV)
		if err != nil {
			return d, err
		}
	}
	clusters := []point{{48.85, 2.35}, {35.68, 139.69}, {40.71, -74.0}, {19.07, 72.87}, {-23.55, -46.63}, {6.52, 3.38}}
	for i := 0; i < c.Items; i++ {
		p := point{rng.Float64()*180 - 90, rng.Float64()*360 - 180}
		switch c.Profile {
		case "normal":
			if rng.Float64() < 0.65 {
				p = clusters[rng.Intn(len(clusters))]
				p.lat += rng.NormFloat64()
				p.lon += rng.NormFloat64()
			}
		case "pessimistic":
			p = points[rng.Intn(len(points))]
		case "adversarial":
			// An atomic hotspot, then a shifting hotspot, then a diffuse tail.
			if i < c.Items*9/10 {
				p = clusters[0]
				if i >= c.Items/2 {
					p = clusters[(i/(max(1, c.Items/10)))%len(clusters)]
				}
			}
		}
		var id protocol.ID
		id[0] = byte(1 + rng.Intn(16))
		id[11] = 1
		collection := protocol.EncodeName(id)
		if c.Profile == "adversarial" {
			collection = "0000000000000001"
		}
		d.Records = append(d.Records, cluster.Record{Collection: collection, Location: location(p), ID: fmt.Sprintf("row-%08d", i), Metrics: []float64{float64(i), p.lat, p.lon}})
	}
	return d, nil
}
func Rate(c Config, index int) float64 {
	return c.Rates[min(len(c.Rates)-1, index*len(c.Rates)/c.Items)]
}
