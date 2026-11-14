package meshhttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/storage"
)

const maxBody = 32 << 20

type failure struct {
	Code    string
	Message string
}

func (f failure) Error() string { return f.Message }
func (f failure) Is(target error) bool {
	if f.Code == "read-changed" {
		return errors.Is(storage.ErrReadChanged, target)
	}
	return code(target) != "unavailable" && f.Code == code(target)
}
func code(err error) string {
	for _, v := range []struct {
		err  error
		code string
	}{
		{storage.ErrReadChanged, "read-changed"}, {storage.ErrInventoryItemTooLarge, "inventory-item-too-large"},
		{causal.ErrConflict, "causal-conflict"}, {causal.ErrDependency, "dependency"}, {storage.ErrMissingData, "missing-data"}, {storage.ErrWrongCluster, "cluster"}, {storage.ErrConflict, "conflict"}, {storage.ErrNotReady, "not-ready"},
		{storage.ErrWriteOverload, "write-overload"}, {storage.ErrFrozen, "frozen"}, {storage.ErrNotOwner, "not-owner"}, {storage.ErrSequence, "sequence"}, {storage.ErrDataCapacity, "capacity"},
		{storage.ErrRhoDiverged, "diverged"},
	} {
		if errors.Is(err, v.err) {
			return v.code
		}
	}
	return "unavailable"
}

// All default clients share this connection pool. Callers can still supply
// Client.HTTP for another explicit timeout or connection budget.
var sharedHTTPClient = &http.Client{
	Timeout: 30 * time.Second,
	Transport: &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		DialContext:         (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:   true,
		MaxIdleConns:        512,
		MaxIdleConnsPerHost: 128,
		MaxConnsPerHost:     128,
		// Under the servers' IdleTimeout (one minute): a connection the
		// server is closing is not reused for a request.
		IdleConnTimeout:       50 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		ExpectContinueTimeout: time.Second,
	},
}

func NewClient() *Client { return &Client{HTTP: sharedHTTPClient} }

type Client struct {
	HTTP         *http.Client
	Authenticate func(*http.Request)
}

func (c *Client) request(ctx context.Context, endpoint, path string, body, out any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(endpoint, "/")+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	// Every mesh request may be sent twice (writes carry their request id,
	// handoff steps their operation): the transport may then resend one
	// that a reused connection lost before any answer, instead of an EOF.
	// A nil value marks the request without sending a header.
	req.Header["Idempotency-Key"] = nil
	if c.Authenticate != nil {
		c.Authenticate(req)
	}
	client := c.HTTP
	if client == nil {
		client = sharedHTTPClient
	}
	response, err := client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	decoder := json.NewDecoder(io.LimitReader(response.Body, maxBody))
	if response.StatusCode != http.StatusOK {
		var f failure
		if err := decoder.Decode(&f); err != nil {
			return fmt.Errorf("cluster RPC status %d: %w", response.StatusCode, err)
		}
		return f
	}
	return decoder.Decode(out)
}

type meshEnvelope struct {
	Response mesh.Response
	Failure  *failure
}

func (c *Client) Exchange(ctx context.Context, endpoint string, request mesh.Request) (mesh.Response, error) {
	var out meshEnvelope
	if err := c.request(ctx, endpoint, "/cluster/mesh", request, &out); err != nil {
		return out.Response, err
	}
	if out.Failure != nil {
		return out.Response, *out.Failure
	}
	return out.Response, nil
}

type Handler struct {
	Mesh      func(context.Context, mesh.Request) (mesh.Response, error)
	Authorize func(*http.Request) error
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		_ = json.NewEncoder(w).Encode(failure{Code: "method", Message: "POST required"})
		return
	}
	if h.Authorize != nil {
		if err := h.Authorize(r); err != nil {
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(failure{Code: "unauthorized", Message: err.Error()})
			return
		}
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	var result any
	pageResponse := false
	var err error
	switch r.URL.Path {
	case "/cluster/mesh":
		var request mesh.Request
		if err = json.NewDecoder(r.Body).Decode(&request); err == nil {
			if h.Mesh == nil {
				err = storage.ErrNotReady
			} else {
				pageResponse = request.Page != nil
				response, meshErr := h.Mesh(r.Context(), request)
				if errors.Is(meshErr, storage.ErrInventoryItemTooLarge) {
					w.WriteHeader(http.StatusRequestEntityTooLarge)
					_ = json.NewEncoder(w).Encode(failure{Code: code(meshErr), Message: meshErr.Error()})
					return
				}
				envelope := meshEnvelope{Response: response}
				if meshErr != nil {
					envelope.Failure = &failure{Code: code(meshErr), Message: meshErr.Error()}
				}
				result = envelope
			}
		}
	default:
		http.NotFound(w, r)
		return
	}
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
		} else {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		refusal := failure{Code: code(err), Message: err.Error()}

		_ = json.NewEncoder(w).Encode(refusal)
		return
	}
	if pageResponse {
		raw, err := json.Marshal(result)
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(failure{Code: code(err), Message: err.Error()})
			return
		}
		if len(raw) > maxBody {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			raw, _ = json.Marshal(failure{Code: code(storage.ErrInventoryItemTooLarge), Message: storage.ErrInventoryItemTooLarge.Error()})
		}
		_, _ = w.Write(raw)
		return
	}
	_ = json.NewEncoder(w).Encode(result)
}
