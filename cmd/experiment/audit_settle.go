package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Unknown telemetry cannot certify quiet. Counts include handoffs, frozen
// transfers and joining processes; overlapping indicators need only be zero.
func transfersOpen(ctx context.Context, mons []string) (int, error) {
	counts := make([]int, len(mons))
	failures := make([]error, len(mons))
	var wg sync.WaitGroup
	slots := make(chan struct{}, 8)
	for i, mon := range mons {
		wg.Add(1)
		go func(i int, mon string) {
			defer wg.Done()
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
			case <-ctx.Done():
				failures[i] = ctx.Err()
				return
			}
			call, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(call, http.MethodGet, mon+"/metrics", nil)
			if err != nil {
				failures[i] = err
				return
			}
			res, err := client.Do(req)
			if err != nil {
				failures[i] = err
				return
			}
			defer res.Body.Close()
			var m struct {
				Handoffs struct {
					Open struct{ Count *int } `json:"open"`
				} `json:"handoffs"`
				Frozen  []string `json:"frozen_transfers"`
				Joining *bool    `json:"joining"`
			}
			err = json.NewDecoder(res.Body).Decode(&m)
			if res.StatusCode != 200 || err != nil || m.Handoffs.Open.Count == nil || *m.Handoffs.Open.Count < 0 || m.Joining == nil {
				failures[i] = fmt.Errorf("audit cannot observe transfers at %s: status=%d decode=%v", mon, res.StatusCode, err)
				return
			}
			counts[i] = *m.Handoffs.Open.Count + len(m.Frozen)
			if *m.Joining {
				counts[i]++
			}
		}(i, mon)
	}
	wg.Wait()
	total := 0
	for _, n := range counts {
		total += n
	}
	return total, errors.Join(failures...)
}

func waitForAuditQuiet(ctx context.Context, mons []string, settle time.Duration) (int, int, error) {
	if settle < 0 {
		return 0, 0, fmt.Errorf("negative audit settlement duration")
	}
	if len(mons) == 0 {
		return 0, 0, fmt.Errorf("no monitor can certify audit settlement")
	}
	if settle > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, settle)
		defer cancel()
	}
	for polls := 1; ; polls++ {
		moving, err := transfersOpen(ctx, mons)
		if err != nil {
			return moving, polls, err
		}
		if moving == 0 {
			return 0, polls, nil
		}
		if settle == 0 {
			return moving, polls, fmt.Errorf("audit still observes %d transfer/join indicators", moving)
		}
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return moving, polls, fmt.Errorf("audit transfers did not settle: %w", ctx.Err())
		case <-timer.C:
		}
	}
}

// An unavailable total has no numeric value. Preserve the failure without
// representing it as an empty collection or changing the audit's pass criteria.
func (r *auditReport) recordTotal(collection string, want, got int64, err error) {
	if err != nil {
		if r.TotalErrors == nil {
			r.TotalErrors = map[string]string{}
		}
		r.TotalErrors[collection] = err.Error()
		return
	}
	if got != want {
		if r.CountMismatches == nil {
			r.CountMismatches = map[string][2]int64{}
		}
		r.CountMismatches[collection] = [2]int64{want, got}
	}
}

func writeAuditReport(out string, report auditReport) error {
	raw, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(out, "audit.json"), raw, 0644); err != nil {
		return err
	}
	fmt.Println(string(raw))
	if !report.Pass {
		return fmt.Errorf("audit failed")
	}
	return nil
}
