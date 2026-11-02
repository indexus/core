package benchmark

import (
	"context"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/indexus/go-indexus-core/indexus"
	"github.com/indexus/go-indexus-core/internal/cluster"
	"github.com/indexus/go-indexus-core/internal/mesh"
)

// summaryKey is one (collection, location prefix) the derived tree must hold.
type summaryKey struct{ collection, location string }

func prefixes(location string) []string {
	out := []string{indexus.BASE64.Root()}
	if location == indexus.BASE64.Root() {
		return out
	}
	for i := 1; i <= len(location); i++ {
		out = append(out, location[:i])
	}
	return out
}

// expectedSummaries folds authoritative records into every ancestor prefix.
// The oracle is the durable data, not the acknowledged set: a write applied
// after its client timed out still belongs to the tree.
// expectedAggregate uses independent scalar accumulation, not production
// Abelian.Sum. Neumaier compensation reduces ordering error for floating sums.
type expectedAggregate struct {
	count                           int
	metrics, compensation, absolute []float64
	integers                        []bool
}

func (a *expectedAggregate) Count() int { return a.count }
func (a *expectedAggregate) Metrics() []float64 {
	out := make([]float64, len(a.metrics))
	for i := range out {
		out[i] = a.metrics[i] + a.compensation[i]
	}
	return out
}
func (a *expectedAggregate) add(metrics []float64) {
	a.count++
	for len(a.metrics) < len(metrics) {
		a.metrics = append(a.metrics, 0)
		a.compensation = append(a.compensation, 0)
		a.absolute = append(a.absolute, 0)
		a.integers = append(a.integers, true)
	}
	for i, x := range metrics {
		old := a.metrics[i]
		next := old + x
		if math.Abs(old) >= math.Abs(x) {
			a.compensation[i] += (old - next) + x
		} else {
			a.compensation[i] += (x - next) + old
		}
		a.metrics[i] = next
		a.absolute[i] += math.Abs(x)
		a.integers[i] = a.integers[i] && math.Trunc(x) == x && a.absolute[i] <= 1<<53
	}
}
func expectedSummaries(records []cluster.Record) map[summaryKey]*expectedAggregate {
	out := map[summaryKey]*expectedAggregate{}
	for _, r := range records {
		for _, prefix := range prefixes(r.Location) {
			key := summaryKey{r.Collection, prefix}
			if out[key] == nil {
				out[key] = &expectedAggregate{}
			}
			if !r.Deleted {
				out[key].add(r.Metrics)
			}
		}
	}
	return out
}

// ownerAnswers asks every node for locations of one collection. Owner-only
// answering means each location must come back from exactly one vnode.
func ownerAnswers(nodes []*indexus.Node, collection string, locations []string) (map[string]*indexus.Abelian, map[string]int, error) {
	values := map[string]*indexus.Abelian{}
	answers := map[string]int{}
	for _, node := range nodes {
		aggregates, err := node.GetAggregates(collection, locations)
		if err != nil {
			return nil, nil, err
		}
		for location, value := range aggregates {
			answers[location]++
			values[location] = value
		}
	}
	return values, answers, nil
}

func abelianClose(want *expectedAggregate, got *indexus.Abelian) bool {
	if got == nil || want.Count() != got.Count() {
		return false
	}
	expected := want.Metrics()
	for i := 0; i < max(len(expected), len(got.Metrics())); i++ {
		a := 0.0
		bound := 1e-10
		if i < len(expected) {
			a = expected[i]
			if want.integers[i] {
				bound = 0
			} else {
				bound = 1e-10 + 1e-12*want.absolute[i]
			}
		}
		b := got.Metric(i)
		if math.IsNaN(a) || math.IsNaN(b) || math.IsInf(a, 0) || math.IsInf(b, 0) || math.Abs(a-b) > bound {
			return false
		}
	}
	return true
}

// rootAgreement prevents errors in different collections from cancelling in
// the global row count. Counts and all metric dimensions must agree per root.
func rootAgreement(nodes []*indexus.Node, collections []string, expected map[string]*expectedAggregate) (rows, conflicts, mismatches int) {
	for _, collection := range collections {
		values, answers, err := ownerAnswers(nodes, collection, []string{indexus.BASE64.Root()})
		if err != nil {
			conflicts++
			mismatches++
			continue
		}
		if answers[indexus.BASE64.Root()] != 1 {
			conflicts++
		}
		got := values[indexus.BASE64.Root()]
		if got != nil {
			rows += got.Count()
		}
		want := expected[collection]
		if want == nil {
			want = &expectedAggregate{}
		}
		if !abelianClose(want, got) {
			mismatches++
		}
	}
	return
}

// rootRows sums, over the dataset's collections, the root total served by the
// owner of `@`. It is the freshness signal sampled during load.
func rootRows(nodes []*indexus.Node, collections []string) (rows int, conflicts int) {
	for _, collection := range collections {
		values, answers, err := ownerAnswers(nodes, collection, []string{indexus.BASE64.Root()})
		if err != nil {
			conflicts++
			continue
		}
		if answers[indexus.BASE64.Root()] != 1 {
			conflicts++
		}
		if value := values[indexus.BASE64.Root()]; value != nil {
			rows += value.Count()
		}
	}
	return rows, conflicts
}

func datasetCollections(d Dataset) []string {
	seen := map[string]bool{}
	var out []string
	for _, r := range d.Records {
		if !seen[r.Collection] {
			seen[r.Collection] = true
			out = append(out, r.Collection)
		}
	}
	sort.Strings(out)
	return out
}

// authoritativeRecords collects every live record from every holder. It
// requires a complete inventory: a frozen or unreachable shard yields an error
// rather than an oracle built on partial data.
func authoritativeRecords(services []*mesh.Service) ([]cluster.Record, error) {
	var records []cluster.Record
	for _, s := range services {
		rows, err := s.Store.CausalInventory()
		if err != nil {
			return nil, err
		}
		for _, snap := range rows {
			records = append(records, snap.Records...)
		}
	}
	return records, nil
}

// summaryAudit compares every prefix of the derived tree with the durable
// records. Count mismatches, metric drift beyond float tolerance and locations
// answered by zero or several owners are all safety failures.
func summaryAudit(m *meshNodes, result *Result, touched []cluster.Record) {
	records, err := authoritativeRecords(m.services())
	if err != nil {
		result.OperationalErrors = append(result.OperationalErrors, "summary audit unavailable: "+err.Error())
		return
	}
	expected := expectedSummaries(records)
	// Include every attempted prefix, even if its records were deleted or never
	// applied. Stale positive totals on empty branches must not escape the audit.
	for _, record := range touched {
		for _, prefix := range prefixes(record.Location) {
			key := summaryKey{record.Collection, prefix}
			if expected[key] == nil {
				expected[key] = &expectedAggregate{}
			}
		}
	}

	byCollection := map[string][]string{}
	for key := range expected {
		byCollection[key.collection] = append(byCollection[key.collection], key.location)
	}
	collections := make([]string, 0, len(byCollection))
	for collection := range byCollection {
		collections = append(collections, collection)
	}
	sort.Strings(collections)
	reported := 0
	report := func(message string) {
		result.SummaryMismatches++
		if reported < 20 {
			result.AuditErrors = append(result.AuditErrors, message)
			reported++
		}
	}
	for _, collection := range collections {
		locations := byCollection[collection]
		sort.Strings(locations)
		values, answers, err := ownerAnswers(m.nodes(), collection, locations)
		if err != nil {
			result.OperationalErrors = append(result.OperationalErrors, "summary audit: "+err.Error())
			return
		}
		for _, location := range locations {
			result.SummaryChecked++
			want := expected[summaryKey{collection, location}]
			switch answers[location] {
			case 1:
			case 0:
				report(fmt.Sprintf("summary %s/%s: no owner answered", collection, location))
				continue
			default:
				report(fmt.Sprintf("summary %s/%s: answered by %d owners", collection, location, answers[location]))
			}
			if got := values[location]; !abelianClose(want, got) {
				report(fmt.Sprintf("summary %s/%s: want count=%d metrics=%v got=%v", collection, location, want.Count(), want.Metrics(), got))
			}
		}
	}
	if result.SummaryMismatches > reported {
		result.AuditErrors = append(result.AuditErrors, fmt.Sprintf("summary: %d further mismatches not listed", result.SummaryMismatches-reported))
	}
}

// updateTicker drives the worker's Update on every node at the configured
// cadence and records the slowest tick. It stands in for cmd/node's background
// job during load.
type updateTicker struct {
	mu       sync.Mutex
	maxMS    float64
	errors   int64
	ticks    int64
	cancel   context.CancelFunc
	finished sync.WaitGroup
}

func startUpdates(ctx context.Context, m *meshNodes, every time.Duration) *updateTicker {
	t := &updateTicker{}
	if !m.config.Summaries || every <= 0 {
		return t
	}
	ctx, t.cancel = context.WithCancel(ctx)
	t.finished.Add(1)
	go func() {
		defer t.finished.Done()
		ticker := time.NewTicker(every)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			t.runOnce(ctx, m)
		}
	}()
	return t
}

func (t *updateTicker) runOnce(ctx context.Context, m *meshNodes) {
	m.refreshViews(ctx)
	for _, node := range m.nodes() {
		begin := time.Now()
		err := node.Update()
		elapsed := float64(time.Since(begin)) / float64(time.Millisecond)
		t.mu.Lock()
		t.ticks++
		t.maxMS = math.Max(t.maxMS, elapsed)
		if err != nil {
			t.errors++
		}
		t.mu.Unlock()
	}
}

func (t *updateTicker) snapshot() (maxMS float64, errors, ticks int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	maxMS, errors, ticks = t.maxMS, t.errors, t.ticks
	t.maxMS = 0
	return maxMS, errors, ticks
}

func (t *updateTicker) failures() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.errors
}

func (t *updateTicker) stop() {
	if t.cancel != nil {
		t.cancel()
	}
	t.finished.Wait()
}

// ConvergenceStep is one observation of the root while waiting for it to
// match the authoritative rows after load.
type ConvergenceStep struct {
	Seconds         float64
	Live, Rows      int
	OwnerConflicts  int
	RootMismatches  int
	UpdateErrors    int64
	InventoryErrors int
}

// converge waits until every collection's root count and metrics equal the authoritative
// scalar sums, driving Update between checks. It returns the delay since the end
// of load (-1 when the drain budget ran out), the final lag and the trace.
func converge(ctx context.Context, m *meshNodes, collections []string, loadEnd time.Time, ticker *updateTicker) (float64, int, []ConvergenceStep) {
	var trace []ConvergenceStep
	live := -1
	expectedRoots := map[string]*expectedAggregate{}
	for live < 0 {
		records, err := authoritativeRecords(m.services())
		if err == nil {
			live = 0
			for _, record := range records {
				if !record.Deleted {
					live++
					if expectedRoots[record.Collection] == nil {
						expectedRoots[record.Collection] = &expectedAggregate{}
					}
					expectedRoots[record.Collection].add(record.Metrics)
				}
			}
			break
		}
		trace = append(trace, ConvergenceStep{
			Seconds:         time.Since(loadEnd).Seconds(),
			UpdateErrors:    ticker.failures(),
			InventoryErrors: 1,
		})
		if ctx.Err() != nil {
			return -1, 0, trace
		}
		ticker.runOnce(ctx, m)
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
	for {
		step := ConvergenceStep{Seconds: time.Since(loadEnd).Seconds(), Live: live}
		step.Rows, step.OwnerConflicts, step.RootMismatches = rootAgreement(m.nodes(), collections, expectedRoots)
		step.UpdateErrors = ticker.failures()
		trace = append(trace, step)
		if step.Rows == step.Live && step.OwnerConflicts == 0 && step.RootMismatches == 0 {
			return step.Seconds, 0, trace
		}
		if ctx.Err() != nil {
			return -1, step.Live - step.Rows, trace
		}
		ticker.runOnce(ctx, m)
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
}
