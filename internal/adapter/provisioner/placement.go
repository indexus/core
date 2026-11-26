package provisioner

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/indexus/go-indexus-core/internal/autoscale"
)

// The provisioner decides on which machine a new vnode starts, from the
// resource facts the machine agents report (autoscale.Place). The hooks only
// report (facts.sh) and apply (spawn.sh). Without facts nothing is decided
// here and spawn.sh keeps its slot-count rule.

// placementMemory is how long a machine just chosen counts as hosting a
// joining vnode before its agent reports it: spawn.sh first accounts the
// fleet, which takes seconds, and two scale-ups decided in that time must not
// land on the same machine.
const placementMemory = 15 * time.Second

// waitingMemory is how long a request that found no machine counts as pending
// without being asked again. A vnode refused for want of a machine asks again
// at every autoscale tick, about a second.
const waitingMemory = placementMemory

// warmingPatience is how long an empty machine that just registered counts as
// supply to come while only its CPU keeps it from being a target. The CPU of
// a start falls within the agent's ten-second window; a machine still hot
// after a minute is not coming, and counts for nothing.
const warmingPatience = time.Minute

// placementHistory bounds the decisions kept for GET /v1/placement.
const placementHistory = 32

// placementRecord is one decision as GET /v1/placement shows it.
type placementRecord struct {
	At         time.Time `json:"at"`
	Requester  string    `json:"requester_id"`
	PreferNear string    `json:"prefer_near"`
	Machines   int       `json:"machines"`
	autoscale.Placement
	// Applied is what the hook did: the kind it placed with ("cap" for the
	// fallback at the machine cap), "" when nothing started.
	Applied string `json:"applied"`
	// Reserve is the ready reserve handed to the hook, nil when unknown.
	Reserve *autoscale.Reserve `json:"reserve,omitempty"`
}

// machineFacts runs the facts hook: one JSON line per machine. It is nil
// when the hook is missing or fails, or when no agent reports.
func machineFacts(dir string) []autoscale.MachineFacts {
	script := filepath.Join(dir, "facts.sh")
	if _, err := os.Stat(script); err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, script)
	cmd.Env = append(os.Environ(), "INDEXUS_LOCAL_DIR="+dir)
	out, err := cmd.Output()
	if err != nil {
		slog.Warn("cannot read machine facts", "err", err)
		return nil
	}
	return parseMachineFacts(out)
}

// parseMachineFacts reads the lines of the facts hook; a line that is not
// {"agent": ..., "facts": {...}} is skipped.
func parseMachineFacts(out []byte) []autoscale.MachineFacts {
	var machines []autoscale.MachineFacts
	lines := bufio.NewScanner(bytes.NewReader(out))
	for lines.Scan() {
		var row struct {
			Agent string                 `json:"agent"`
			Facts autoscale.MachineFacts `json:"facts"`
		}
		if json.Unmarshal(lines.Bytes(), &row) != nil || row.Agent == "" {
			continue
		}
		row.Facts.Machine = row.Agent
		machines = append(machines, row.Facts)
	}
	return machines
}

// decidePlacement chooses the machine of the vnode requester asked for and
// returns the decision with the environment that hands it to spawn.sh. The
// environment is nil when there is nothing to hand over: no resource-aware hook is available. A resource refusal is explicit so the
// hook cannot replace it with an unchecked free slot.
func (s *Server) decidePlacement(machines []autoscale.MachineFacts, requester, preferNear string) (placementRecord, []string) {
	record := placementRecord{At: time.Now(), Requester: requester, PreferNear: preferNear, Machines: len(machines)}
	if len(machines) == 0 {
		record.Placement = autoscale.Placement{Kind: autoscale.PlaceSlots, Reason: "no resource facts: slot-count rule of the hook"}
		return record, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, m := range machines {
		if at, ok := s.placed[m.Machine]; ok && record.At.Sub(at) < placementMemory && m.Receiving == 0 {
			machines[i].Receiving = 1
		}
	}
	record.Placement = autoscale.Place(machines, requester, true)
	var atCap autoscale.Placement
	if record.Kind == autoscale.PlaceNew && record.Machine == "" {
		atCap = autoscale.Place(machines, requester, false)
	}
	if r := s.relief[autoscale.MachineOf(machines, requester)]; r != nil && r.asking && r.owner == requester {
		r.dest = record.Machine
	}
	if record.Machine != "" {
		if s.placed == nil {
			s.placed = map[string]time.Time{}
		}
		s.placed[record.Machine] = record.At
	}
	if record.Kind == autoscale.PlaceSlots {
		return record, nil
	}
	kind := record.Kind
	if kind == "" {
		kind = "refuse"
	}
	env := []string{
		"INDEXUS_PLACE_KIND=" + kind,
		"INDEXUS_PLACE_AGENT=" + record.Machine,
		"INDEXUS_PLACE_REASON=" + record.Reason,
		"INDEXUS_PLACE_MACHINES=" + strconv.Itoa(len(machines)),
		"INDEXUS_PLACE_CAP_AGENT=" + atCap.Machine,
		"INDEXUS_PLACE_CAP_REASON=" + atCap.Reason,
	}
	pending := s.pendingLocked(requester, preferNear, record)
	if reserve, ok := autoscale.ReadyReserve(machines, record.Machine, s.ReadyReservePct, pending, s.freshLocked(machines, record.At)); ok {
		record.Reserve = &reserve
		env = append(env, "INDEXUS_READY_RESERVE_DEFICIT="+strconv.Itoa(reserve.Boots()),
			fmt.Sprintf("INDEXUS_RESERVE_DETAIL=floor=%d,pending=%d,ready=%d,warming=%d", reserve.Floor, reserve.Pending, reserve.Ready, reserve.Warming))
	}
	return record, env
}

// pendingLocked notes whether the request found a machine and returns how
// many distinct requesters wait for one. A vnode has one scale-up in flight
// (SCALE-1), so a requester is one need however often it asks again.
func (s *Server) pendingLocked(requester, preferNear string, record placementRecord) int {
	if s.waiting == nil {
		s.waiting = map[string]time.Time{}
	}
	key := requester
	if key == "" {
		key = preferNear
	}
	delete(s.waiting, key)
	if record.Kind == autoscale.PlaceNew && record.Machine == "" {
		s.waiting[key] = record.At
	}
	for k, at := range s.waiting {
		if record.At.Sub(at) >= waitingMemory {
			delete(s.waiting, k)
		}
	}
	return len(s.waiting)
}

// freshLocked is the machines that first reported less than warmingPatience
// ago; it forgets the machines that report no more.
func (s *Server) freshLocked(machines []autoscale.MachineFacts, now time.Time) map[string]bool {
	seen := make(map[string]time.Time, len(machines))
	fresh := map[string]bool{}
	for _, m := range machines {
		at, ok := s.seen[m.Machine]
		if !ok {
			at = now
		}
		seen[m.Machine] = at
		fresh[m.Machine] = now.Sub(at) < warmingPatience
	}
	s.seen = seen
	return fresh
}

// appliedPlacement reads "placed kind=K agent=A" from the hook's output.
func appliedPlacement(out string) string {
	for _, line := range strings.Split(out, "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), "placed kind="); ok {
			kind, _, _ := strings.Cut(rest, " ")
			return kind
		}
	}
	return ""
}

// notePlacement logs a decision and keeps it for GET /v1/placement.
func (s *Server) notePlacement(record placementRecord) {
	slog.Info("placement decided", "kind", record.Kind, "machine", record.Machine, "reason", record.Reason,
		"applied", record.Applied, "requester", record.Requester, "prefer_near", record.PreferNear, "machines", record.Machines)
	decided := record.Kind
	switch {
	case decided == "":
		decided = "none"
	case decided == autoscale.PlaceNew && record.Machine == "":
		decided = "new_wait"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.placementDecided == nil {
		s.placementDecided, s.placementApplied = map[string]int{}, map[string]int{}
	}
	s.placementDecided[decided]++
	if record.Applied != "" {
		s.placementApplied[record.Applied]++
	}
	s.placements = append(s.placements, record)
	if len(s.placements) > placementHistory {
		s.placements = s.placements[1:]
	}
}

// placement serves the placement metrics: decisions and applications counted
// by kind, and the last decisions with their reason.
func (s *Server) placement(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	s.mu.Lock()
	body := map[string]any{"decided": copyCounts(s.placementDecided), "applied": copyCounts(s.placementApplied), "last": append([]placementRecord{}, s.placements...)}
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, body)
}

func copyCounts(counts map[string]int) map[string]int {
	out := make(map[string]int, len(counts))
	for k, v := range counts {
		out[k] = v
	}
	return out
}
