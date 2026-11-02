package mesh

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/storage"
)

// Writer keeps an untrusted routing view. Durable authority on the target disk
// remains the only permission to acknowledge a write.
type Writer struct {
	known knowledgePeers
	peers Transport
	seeds []string

	mu       sync.Mutex
	replica  *causal.TopologyReplica
	root     protocol.VNodeDescriptor
	genesis  causal.Genesis
	direct   uint64
	forward  uint64
	refresh  uint64
	requests uint64
}

type WriterStats struct {
	Requests, Direct, Forwarded, Refreshes uint64
	Active                                 int
	Digest                                 causal.Digest
}

func NewWriter(ctx context.Context, peers Transport, seeds []string) (*Writer, error) {
	if peers == nil || len(seeds) == 0 {
		return nil, fmt.Errorf("writer requires transport and at least one seed")
	}
	w := &Writer{peers: peers, seeds: append([]string(nil), seeds...)}
	if err := w.refreshView(ctx); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *Writer) mergeLocked(k Knowledge) error {
	if k.Genesis.Cluster == "" {
		return nil
	}
	if w.replica == nil {
		replica, err := causal.NewTopologyReplica(k.Root, k.Genesis)
		if err != nil {
			return err
		}
		if err := replica.Merge(k.Delta); err != nil {
			return err
		}
		w.replica, w.root, w.genesis = replica, k.Root, k.Genesis
		return nil
	} else if w.root != k.Root || w.genesis != k.Genesis {
		return storage.ErrWrongCluster
	}
	return w.replica.Merge(k.Delta)
}

func (w *Writer) refreshView(ctx context.Context) error {
	var failures []error
	succeeded := false
	for _, host := range w.seeds {
		known := w.known.get(host)
		response, err := w.peers.Exchange(ctx, host, Request{Kind: "exchange", KnownKnowledge: known})
		// Empty piggybacks are valid on ordinary replies, but an exchange
		// without cluster identity cannot establish or refresh a routing view.
		if err == nil && response.Knowledge.Genesis.Cluster == "" && (known == (causal.Digest{}) || response.KnowledgeVersion != known) {
			err = causal.ErrDependency
		}
		if err == nil {
			w.mu.Lock()
			err = mergeKnowledgeResponse(response, known, w.mergeLocked)
			if err == nil && response.KnowledgeVersion != (causal.Digest{}) {
				w.known.put(host, response.KnowledgeVersion)
			}
			w.mu.Unlock()
			if err == nil {
				succeeded = true
				continue
			}
			if errors.Is(err, storage.ErrWrongCluster) {
				return err
			}
		}
		failures = append(failures, err)
	}
	if succeeded {
		w.mu.Lock()
		w.refresh++
		w.mu.Unlock()
		return nil
	}
	return errors.Join(failures...)
}

func (w *Writer) targetLocked(record storage.Record) (causal.Holder, error) {
	if w.replica == nil {
		return causal.Holder{}, causal.ErrDependency
	}
	zone, err := protocol.NewZoneKey(record.Collection, record.Location)
	if err != nil {
		return causal.Holder{}, err
	}
	return w.replica.Route(zone.ID)
}

func (w *Writer) route(record storage.Record) (causal.Holder, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.targetLocked(record)
}

// Write holds the mutex only while reading or merging the topology CRDT. Calls
// through one writer may overlap; durable authority at the target still decides
// whether each routed mutation can be acknowledged.
func (w *Writer) Write(ctx context.Context, requestID string, record storage.Record) (Response, error) {
	w.mu.Lock()
	w.requests++
	w.mu.Unlock()
	for attempt := 0; attempt < 3; attempt++ {
		target, err := w.route(record)
		if err != nil {
			if err = w.refreshView(ctx); err != nil {
				return Response{}, err
			}
			continue
		}
		known := w.known.get(target.Host)
		response, callErr := w.peers.Exchange(ctx, target.Host, Request{Kind: "write", RequestID: requestID, Record: &record, KnownKnowledge: known})
		w.mu.Lock()
		mergeErr := mergeKnowledgeResponse(response, known, w.mergeLocked)
		if mergeErr == nil && response.KnowledgeVersion != (causal.Digest{}) {
			w.known.put(target.Host, response.KnowledgeVersion)
		}
		if callErr == nil {
			if mergeErr != nil {
				w.mu.Unlock()
				return response, mergeErr
			}
			if response.AppliedBy == target {
				w.direct++
			} else {
				w.forward++
			}
			w.mu.Unlock()
			return response, nil
		}
		w.mu.Unlock()
		if mergeErr != nil {
			return response, errors.Join(callErr, mergeErr)
		}
		if errors.Is(callErr, storage.ErrNotOwner) || errors.Is(callErr, storage.ErrNotReady) || errors.Is(callErr, causal.ErrDependency) {
			continue
		}
		// A verified version-only response is still a server response. Only an
		// absent bundle AND version can indicate a transport failure requiring
		// endpoint refresh; otherwise preserve the server's capacity/error result.
		if !response.hasKnowledge() {
			if err := w.refreshView(ctx); err == nil {
				continue
			}
		}
		return response, callErr
	}
	return Response{}, storage.ErrNotReady
}

func (w *Writer) Stats() WriterStats {
	w.mu.Lock()
	defer w.mu.Unlock()
	stats := WriterStats{Requests: w.requests, Direct: w.direct, Forwarded: w.forward, Refreshes: w.refresh}
	if w.replica != nil {
		stats.Active = w.replica.Current().Len()
		stats.Digest = w.replica.Digest()
	}
	return stats
}
