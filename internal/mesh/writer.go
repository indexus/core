package mesh

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// Writer keeps an untrusted routing view. Durable authority on the target disk
// remains the only permission to acknowledge a write.
type Writer struct {
	known knowledgePeers
	peers Transport
	seeds []string

	mu       sync.Mutex // short routing/stat publication only
	mergeMu  sync.Mutex // serialize metadata work outside the routing lock
	replica  *causal.TopologyReplica
	root     tree.VNodeDescriptor
	genesis  causal.Genesis
	direct   uint64
	forward  uint64
	refresh  uint64
	requests uint64
	// Exact-zone hints learned from successful ACKs, bounded like peer cursors.
	// They are never membership facts or permission to write at the destination.
	routes     map[tree.Key]causal.Holder
	routeOrder []tree.Key
	routeNext  int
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

func (w *Writer) mergeKnowledge(k Knowledge) error {
	if k.Genesis.Cluster == "" {
		return nil
	}
	w.mergeMu.Lock()
	defer w.mergeMu.Unlock()
	w.mu.Lock()
	base, root, genesis := w.replica, w.root, w.genesis
	w.mu.Unlock()
	var replica *causal.TopologyReplica
	if base == nil {
		var err error
		replica, err = causal.NewTopologyReplica(k.Root, k.Genesis)
		if err != nil {
			return err
		}
	} else {
		if root != k.Root || genesis != k.Genesis {
			return storage.ErrWrongCluster
		}
		// Published replicas stay immutable. Clone is O(1); expensive merge
		// validation cannot hold the lock used by routes or successful ACKs.
		replica = base.Clone()
	}
	if err := replica.Merge(k.Delta); err != nil {
		return err
	}
	w.mu.Lock()
	w.replica, w.root, w.genesis = replica, k.Root, k.Genesis
	w.mu.Unlock()
	return nil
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
			err = mergeKnowledgeResponse(response, known, w.mergeKnowledge, nil)
			if err == nil && response.KnowledgeVersion != (causal.Digest{}) {
				w.known.put(host, response.KnowledgeVersion)
			}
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
	zone, err := tree.NewZoneKey(record.Collection, record.Location)
	if err != nil {
		return causal.Holder{}, err
	}
	if holder, ok := w.routes[zone.Key()]; ok && holder.Valid() {
		return holder, nil
	}
	return w.replica.Route(zone.ID)
}

func (w *Writer) rememberRoute(record storage.Record, holder causal.Holder) {
	zone, err := tree.NewZoneKey(record.Collection, record.Location)
	if err != nil || !holder.Valid() {
		return
	}
	if w.routes == nil {
		w.routes = map[tree.Key]causal.Holder{}
	}
	key := zone.Key()
	if _, ok := w.routes[key]; !ok {
		if len(w.routeOrder) < knowledgePeerLimit {
			w.routeOrder = append(w.routeOrder, key)
		} else {
			delete(w.routes, w.routeOrder[w.routeNext])
			w.routeOrder[w.routeNext] = key
			w.routeNext = (w.routeNext + 1) % knowledgePeerLimit
		}
	}
	w.routes[key] = holder
}

func (w *Writer) route(record storage.Record) (causal.Holder, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.targetLocked(record)
}

// Write holds the routing mutex only for short reads and publication. Calls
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
		response, callErr := w.peers.Exchange(ctx, target.Host, Request{Kind: "write", RequestID: requestID, Record: &record, KnownKnowledge: known, AsyncKnowledge: true})
		w.mu.Lock()
		if callErr == nil {
			// An ACK already identifies the applier. Learning this exact-zone
			// route needs no global CRDT merge, even with an older peer's reply.
			w.rememberRoute(record, response.AppliedBy)
			if response.AppliedBy == target {
				w.direct++
			} else {
				w.forward++
			}
			w.mu.Unlock()
			return response, nil
		}
		zone, zoneErr := tree.NewZoneKey(record.Collection, record.Location)
		if zoneErr == nil && w.routes[zone.Key()] == target {
			w.routes[zone.Key()] = causal.Holder{}
		}
		w.mu.Unlock()
		// Legacy metadata-bearing refusals still require validation. Compact
		// replies identify a server result without pretending to prove a view.
		mergeErr := mergeKnowledgeResponse(response, known, w.mergeKnowledge, nil)
		if mergeErr == nil && response.KnowledgeVersion != (causal.Digest{}) {
			w.known.put(target.Host, response.KnowledgeVersion)
		}
		if mergeErr != nil {
			return response, errors.Join(callErr, mergeErr)
		}
		if errors.Is(callErr, storage.ErrNotOwner) || errors.Is(callErr, storage.ErrNotReady) || errors.Is(callErr, causal.ErrDependency) {
			if response.AsyncKnowledge {
				if err := w.refreshView(ctx); err != nil {
					return response, errors.Join(callErr, err)
				}
			}
			continue
		}
		// A verified version-only response is still a server response. Only an
		// absent bundle AND version can indicate a transport failure requiring
		// endpoint refresh; otherwise preserve the server's capacity/error result.
		if !response.AsyncKnowledge && !response.hasKnowledge() {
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
