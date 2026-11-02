package monitoring

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"

	"time"

	indexus "github.com/indexus/go-indexus-core/indexus"
	"github.com/indexus/go-indexus-core/internal/adapter/observability/logging"
)

// Service is the part of the node the monitoring endpoints report on.
type Service interface {
	Name() string
	Acknowledged() ([]indexus.Contact, error)
	Registered() ([]indexus.Contact, error)
	Routing() ([]indexus.Contact, error)
	Ownership() (map[string]map[string]map[string]any, error)
	OwnershipStats() (collections, zones int)
	Items() int
	AutoscaleSnapshot() map[string]any
	ClientReady() bool
}

type Handler struct {
	service Service
	version string
	tlsDir  string
	started time.Time
	server  *http.Server
}

// NewHttpHandler wires the monitoring endpoints. A non-empty tlsDir must hold
// server.crt and server.key.
func NewHttpHandler(tlsDir string, service Service, version string) *Handler {
	handler := &Handler{
		service: service,
		version: version,
		tlsDir:  tlsDir,
		started: time.Now(),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/health", handler.Health)
	mux.HandleFunc("/status", handler.Status)
	mux.HandleFunc("/acknowledged", hosts(service.Acknowledged))
	mux.HandleFunc("/registered", hosts(service.Registered))
	mux.HandleFunc("/routing", hosts(service.Routing))
	mux.HandleFunc("/ownership", handler.Ownership)
	mux.HandleFunc("/count", handler.Count)
	mux.HandleFunc("/autoscale", handler.Autoscale)

	handler.server = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       time.Minute,
		ErrorLog:          logging.StdLogger(slog.LevelWarn),
	}

	return handler
}

// Serve runs until Shutdown is called, then returns http.ErrServerClosed.
func (h *Handler) Serve(lis net.Listener) error {
	slog.Info("monitoring server listening", "addr", lis.Addr().String(), "tls", h.tlsDir != "")

	if h.tlsDir != "" {
		return h.server.ServeTLS(lis, h.tlsDir+"/server.crt", h.tlsDir+"/server.key")
	}
	return h.server.Serve(lis)
}

// Shutdown stops accepting connections and waits for in-flight requests.
func (h *Handler) Shutdown(ctx context.Context) error {
	return h.server.Shutdown(ctx)
}

// Health reports whether the durable runtime has activated this vnode.
func (h *Handler) Health(w http.ResponseWriter, r *http.Request) {
	if !h.service.ClientReady() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "joining"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// Status is the single call an operator needs: what runs, since when, how much
// work is pending and how much of the ring this node holds. It reports the item
// total as last measured by the background pass rather than counting inline, so
// a loaded node still answers; /count is there for an exact figure.
//
// Zone/collection counts come from OwnershipStats (XOR owned index), not
// Ownership()/Browse, so /status never contends on Collection.mu with the
// protocol path (Get, Transfer, Count, applyZone).
func (h *Handler) Status(w http.ResponseWriter, r *http.Request) {
	collections, zones := h.service.OwnershipStats()
	peers, err := h.service.Registered()
	if err != nil {
		writeError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"name":         h.service.Name(),
		"version":      h.version,
		"uptime_s":     int64(time.Since(h.started).Seconds()),
		"peers":        len(peers),
		"collections":  collections,
		"zones":        zones,
		"items":        h.service.Items(),
		"client_ready": h.service.ClientReady(),
		"autoscale":    h.service.AutoscaleSnapshot(),
	})
}

// Ownership lists the zones this node answers for (cached snapshot; never
// waits on Collection.mu — may be briefly stale during exclusive writes).
func (h *Handler) Ownership(w http.ResponseWriter, r *http.Request) {
	body, err := h.service.Ownership()
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, body)
}

// Queue reports the ingress backlog and, when it is not draining, the errors
// holding it there.

// Count reports the last background MeasureItems totals (same atomics as
// /status). It does not walk the collection on the request path.
func (h *Handler) Count(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"count": h.service.Items(),
	})
}

// Leave hands every owned zone over to peers, then snapshots. The autoscaler
// calls it before terminating an instance.

// Autoscale exposes the insert window and the hysteresis state behind scaling.
func (h *Handler) Autoscale(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, h.service.AutoscaleSnapshot())
}

// Checkpoint flushes a local snapshot when the WAL is dirty, then zone snaps.

// Snapshots lists object-store keys under zones/, nodes/, and snapshots/.

// SnapshotsClear deletes object-store keys under zones/, nodes/, and snapshots/.

// hosts renders one of the routing tables as a list of hosts.
func hosts(list func() ([]indexus.Contact, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		contacts, err := list()
		if err != nil {
			writeError(w, err)
			return
		}

		body := make([]string, 0, len(contacts))
		for _, contact := range contacts {
			body = append(body, contact.Host())
		}
		writeJSON(w, http.StatusOK, map[string][]string{"hosts": body})
	}
}

func writeJSON(w http.ResponseWriter, code int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(data)
}

func writeError(w http.ResponseWriter, err error) {
	writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
}
