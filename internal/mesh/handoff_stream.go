package mesh

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/metrics"
	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// A handoff streams a region to its receiver (HANDOFF-STREAM):
//
//   - The copy goes in pages of at most preloadPageRecords rows (whole zones),
//     each one bounded request, instead of one request carrying the region.
//   - A later round sends only the zones the receiver does not hold yet; the
//     others advance through the mutation mirror from the receiver's progress.
//   - The donor runs each operation once, in the background, for at most
//     handoffJobTimeout. A request waits handoffWait for it and otherwise
//     answers not-ready; a retry joins the same job instead of starting over.
//
// The receiver needs nothing new: a preload already accepts any subset of
// the region's zones and answers its progress per zone.
const handoffJobTimeout = 30 * time.Minute

// Variables only so tests can shrink them.
var (
	preloadPageRecords = 2000
	handoffWait        = 20 * time.Second
)

// ErrHandoffPending answers a handoff request whose job is still running. It
// is not-ready on the wire, so callers retry.
var ErrHandoffPending = fmt.Errorf("%w: handoff in progress", storage.ErrNotReady)

// ErrNotNeeded answers a new joiner when the donor is no longer under
// pressure: a joiner that waited "busy" through a spike must not join after
// it, move data for nothing and be folded away again. The joiner leaves.
var ErrNotNeeded = errors.New("donor no longer needs a peer")

type handoffJob struct {
	done chan struct{}
	err  error
}

type handoffJobs struct {
	mu   sync.Mutex
	jobs map[string]*handoffJob
	// known is the receiver's progress per operation; only the donor's
	// handoff worker, serialized by handoffMu, reads or writes it.
	known map[string]map[string]uint64
}

func (j *handoffJobs) progress(operation string) map[string]uint64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.known == nil {
		j.known = map[string]map[string]uint64{}
	}
	if j.known[operation] == nil {
		j.known[operation] = map[string]uint64{}
	}
	return j.known[operation]
}

func (j *handoffJobs) forget(operation string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	delete(j.known, operation)
}

// handoffAsync runs request as the single background job of its operation
// and waits for it at most wait (or until ctx ends).
func (s *Service) handoffAsync(ctx context.Context, request Request, wait time.Duration) error {
	key := request.Operation
	if request.Warm {
		key += "#warm"
	}
	s.jobs.mu.Lock()
	if s.jobs.jobs == nil {
		s.jobs.jobs = map[string]*handoffJob{}
	}
	job := s.jobs.jobs[key]
	if job == nil {
		// A donor serves one joiner at a time. Another joiner's request is
		// answered "busy" at once instead of queuing a job behind it: a queued
		// job captures the donor's region later, conflicts with the first
		// handoff, and keeps the joiner's call open until it times out.
		for other := range s.jobs.jobs {
			if strings.TrimSuffix(other, "#warm") != request.Operation {
				s.jobs.mu.Unlock()
				metrics.Handoffs.Busy.Add(1)
				return ErrHandoffPending
			}
		}
		job = &handoffJob{done: make(chan struct{})}
		s.jobs.jobs[key] = job
		go func() {
			jobCtx, cancel := context.WithTimeout(context.Background(), handoffJobTimeout)
			defer cancel()
			job.err = s.handoff(jobCtx, request)
			s.jobs.mu.Lock()
			delete(s.jobs.jobs, key)
			s.jobs.mu.Unlock()
			close(job.done)
		}()
	}
	s.jobs.mu.Unlock()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-job.done:
		return job.err
	case <-timer.C:
		return ErrHandoffPending
	case <-ctx.Done():
		return ctx.Err()
	}
}

// copyAndMirror brings the receiver up to offer's snapshots. known holds the
// receiver's progress per zone from earlier rounds of the same handoff and is
// updated in place: zones it lacks are preloaded in pages, the others only
// mirror their new mutations.
func (s *Service) copyAndMirror(ctx context.Context, offer storage.CausalTransfer, known map[string]uint64) error {
	target := offer.Certificate.Outputs[0].Holder.Host
	if err := s.shipCatalog(ctx, target); err != nil {
		return err
	}
	var page []storage.Snapshot
	rows := 0
	flushAlways := func() error {
		part := wireTransfer(offer)
		part.Snapshots = page
		response, err := s.call(ctx, target, Request{Kind: "preload", Transfer: &part})
		if err != nil {
			return err
		}
		for k, v := range response.Progress {
			known[k] = v
		}
		page, rows = nil, 0
		return nil
	}
	flush := func() error {
		if len(page) == 0 {
			return nil
		}
		return flushAlways()
	}
	for _, snap := range offer.Snapshots {
		if _, ok := known[zoneKey(snap)]; ok {
			continue
		}
		if rows > 0 && rows+len(snap.Records) > preloadPageRecords {
			if err := flush(); err != nil {
				return err
			}
		}
		page = append(page, snap)
		rows += len(snap.Records)
	}
	if rows == 0 && len(page) == 0 {
		// Nothing new to copy: still preload once, so the receiver sees this
		// offer's certificate and answers its current progress. An empty
		// region preloads whole; otherwise its smallest zone stands in.
		if len(offer.Snapshots) == 0 {
			page = offer.Snapshots
		} else {
			smallest := offer.Snapshots[0]
			for _, snap := range offer.Snapshots[1:] {
				if len(snap.Records) < len(smallest.Records) {
					smallest = snap
				}
			}
			page = []storage.Snapshot{smallest}
		}
		if err := flushAlways(); err != nil {
			return err
		}
	} else if err := flush(); err != nil {
		return err
	}
	return s.mirrorOffer(ctx, offer, known)
}

// mirrorOffer sends only mutations after an acknowledged durable preload.
func (s *Service) mirrorOffer(ctx context.Context, offer storage.CausalTransfer, known map[string]uint64) error {
	return s.mirrorOfferPrepared(ctx, offer, known, false)
}

func (s *Service) mirrorOfferPrepared(ctx context.Context, offer storage.CausalTransfer, known map[string]uint64, prepared bool) error {
	target := offer.Certificate.Outputs[0].Holder.Host
	ranges := make([]storage.MutationRange, 0, len(offer.Snapshots))
	for _, snap := range offer.Snapshots {
		after, ok := known[zoneKey(snap)]
		if !ok || after > snap.Seq {
			return storage.ErrSequence
		}
		if after < snap.Seq {
			ranges = append(ranges, storage.MutationRange{Zone: snap.Zone, After: after, Through: snap.Seq})
		}
	}
	for start := 0; start < len(ranges); start += mirrorBatchZones {
		part := ranges[start:min(start+mirrorBatchZones, len(ranges))]
		batch, err := s.Store.MutationsBatch(part)
		if err != nil {
			return err
		}
		if len(batch) > 0 {
			call := s.call
			if prepared {
				call = s.exchangePrepared
			}
			if _, err = call(ctx, target, Request{Kind: "mirror", Operation: offer.Certificate.Operation, Batch: batch}); err != nil {
				return err
			}
		}
		for _, r := range part {
			known[zoneKey(storage.Snapshot{Zone: r.Zone})] = r.Through
		}
	}
	return nil
}

func zoneKey(snap storage.Snapshot) string { return zoneKeyOf(snap.Zone) }
func zoneKeyOf(z tree.ZoneKey) string      { return z.Collection + "\x00" + z.Location }

// An emitted zone cannot thaw. If installation or its ACK was lost, replay the
// same proof before proceeding; the receiver must preserve later live writes.
func (s *Service) resumeZoneInstalls(ctx context.Context, transfer storage.CausalTransfer) error {
	states, err := s.Store.TransferZones(transfer.Certificate.Operation)
	if err != nil {
		return err
	}
	batchSize := s.FlipUnitZones
	if batchSize < 1 {
		batchSize = flipUnitZones
	}
	var proofs []causal.ZoneTransfer
	var keys []tree.ZoneKey
	flush := func() error {
		if len(proofs) == 0 {
			return nil
		}
		install := Request{Kind: "install-zone", Operation: transfer.Certificate.Operation, ZoneTransfers: proofs, ZoneTransfer: &proofs[0]}
		_, err := s.exchangePrepared(ctx, transfer.Certificate.Outputs[0].Holder.Host, install)
		if err == nil {
			err = s.Store.AckZoneInstalls(transfer.Certificate.Operation, keys)
		}
		proofs, keys = nil, nil
		return err
	}
	for _, st := range states {
		if !st.Transferred || st.Acked {
			continue
		}
		rows, err := s.Store.ZoneTransfers(st.Zone)
		if err != nil {
			return err
		}
		found := false
		for _, proof := range rows {
			if proof.Operation == transfer.Certificate.Operation {
				proofs, keys = append(proofs, proof), append(keys, st.Zone)
				found = true
				break
			}
		}
		if !found {
			return storage.ErrNotReady
		}
		if len(proofs) == batchSize {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	return flush()
}

// transferLotBytes targets small grouped lots; a single zone up to
// transferZoneBytes travels alone. Anything larger is refused before fencing.
const (
	transferLotBytes  = 1 << 20
	transferZoneBytes = 8 << 20
)

// copyLot prepares one byte-bounded slice of unit while its donor stays
// writable, then converges recent mutations via ZoneSeqs without re-reading
// full zone payloads on every catch-up attempt.
func (s *Service) copyLot(ctx context.Context, transfer storage.CausalTransfer, unit []tree.ZoneKey, known map[string]uint64) ([]tree.ZoneKey, error) {
	snaps, err := s.Store.Snapshots(ctx, unit, transferLotBytes)
	if err != nil {
		return nil, err
	}
	part := wireTransfer(transfer)
	var keys []tree.ZoneKey
	var bytes int
	allKnown := true
	for _, snap := range snaps {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		raw, err := json.Marshal(snap)
		if err != nil {
			return nil, err
		}
		if len(raw) > transferZoneBytes {
			return nil, storage.ErrInventoryItemTooLarge
		}
		if len(part.Snapshots) > 0 && bytes+len(raw) > transferLotBytes {
			break
		}
		bytes += len(raw)
		part.Snapshots = append(part.Snapshots, snap)
		keys = append(keys, snap.Zone)
		if _, ok := known[zoneKey(snap)]; !ok {
			allKnown = false
		}
	}
	if len(keys) == 0 {
		return nil, nil
	}
	lastPending := uint64(0)
	for attempt := 0; attempt < 4; attempt++ {
		var err error
		if attempt == 0 && !allKnown {
			err = s.copyAndMirror(ctx, part, known)
		} else {
			err = s.mirrorOffer(ctx, part, known)
		}
		if err != nil {
			return nil, err
		}
		seqs, err := s.Store.ZoneSeqs(keys)
		if err != nil {
			return nil, err
		}
		pending := uint64(0)
		for i, seq := range seqs {
			after, ok := known[zoneKeyOf(keys[i])]
			if !ok || after > seq {
				return nil, storage.ErrSequence
			}
			pending += seq - after
			part.Snapshots[i].Seq = seq
		}
		bounded := attempt > 0 && pending <= lastPending && pending <= uint64(len(keys))/freezeBacklogDivisor
		if pending == 0 || bounded || (attempt > 0 && pending <= freezeBacklogFloor) {
			return keys, nil
		}
		lastPending = pending
	}
	return nil, protocol.ErrRhoDiverged
}
