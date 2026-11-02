package peer

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	indexus "github.com/indexus/go-indexus-core/indexus"
)

type fakeOrigin struct {
	name string
	ips  map[string]any
	port int
}

func (f *fakeOrigin) ID() []byte                                        { return nil }
func (f *fakeOrigin) Name() string                                      { return f.name }
func (f *fakeOrigin) IPs() map[string]any                               { return f.ips }
func (f *fakeOrigin) Port() int                                         { return f.port }
func (f *fakeOrigin) IP() string                                        { return "" }
func (f *fakeOrigin) Host() string                                      { return "" }
func (f *fakeOrigin) Ping(indexus.Contact) (indexus.Contact, error)     { return nil, nil }
func (f *fakeOrigin) Neighbors(indexus.Peer) ([]indexus.Contact, error) { return nil, nil }
func (f *fakeOrigin) Random(indexus.Peer) (indexus.Contact, error)      { return nil, nil }
func (f *fakeOrigin) Transfer(indexus.Peer, indexus.Key, []*indexus.Item) (string, error) {
	return f.name, nil
}
func (f *fakeOrigin) Copy(origin indexus.Peer, key indexus.Key, items []*indexus.Item) (string, error) {
	return f.Transfer(origin, key, items)
}
func (f *fakeOrigin) Get(string, string, bool, indexus.Visited, bool) (indexus.Contact, *indexus.Set, error) {
	return nil, nil, nil
}
func (f *fakeOrigin) Children(string, string) (map[string]*indexus.ChildEntry, error) {
	return nil, nil
}
func (f *fakeOrigin) New(*indexus.Item, string, indexus.Visited) error    { return nil }
func (f *fakeOrigin) Delete(*indexus.Item, string, indexus.Visited) error { return nil }

func TestNewContactSetsPrimaryIP(t *testing.T) {
	c := NewContact("PeerAAAAAAAAAAAA", map[string]any{"127.0.0.1": nil}, 21010).(*Contact)
	if c.IP() != "127.0.0.1" {
		t.Fatalf("IP=%q want 127.0.0.1", c.IP())
	}
	host := c.Host()
	if host != "PeerAAAAAAAAAAAA@127.0.0.1|21010" {
		t.Fatalf("Host=%q", host)
	}
}

func newServerContact(t *testing.T, handler http.HandlerFunc) (*httptest.Server, *Contact) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	u := srv.Listener.Addr().(interface{ String() string }).String()
	host, port := splitHostPort(t, u)

	c := &Contact{
		name: "peer",
		ips:  map[string]any{host: nil},
		ip:   host,
		port: port,
	}
	return srv, c
}

func splitHostPort(t *testing.T, addr string) (string, int) {
	t.Helper()
	host, portStr, err := splitAddr(addr)
	if err != nil {
		t.Fatalf("split addr %q: %v", addr, err)
	}
	port := 0
	for _, r := range portStr {
		port = port*10 + int(r-'0')
	}
	return host, port
}

func splitAddr(addr string) (string, string, error) {
	for i := len(addr) - 1; i >= 0; i-- {
		if addr[i] == ':' {
			return addr[:i], addr[i+1:], nil
		}
	}
	return addr, "", nil
}

func TestPingPropagatesNon2xxAsError(t *testing.T) {
	_, c := newServerContact(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})

	origin := &fakeOrigin{name: "self", ips: map[string]any{"127.0.0.1": nil}, port: 1}
	got, err := c.Ping(origin)
	if err == nil {
		t.Fatalf("Ping must return an error on non-2xx response")
	}
	if got != nil {
		t.Fatalf("Ping must not return a contact on non-2xx response, got %#v", got)
	}
}

func TestPingHappyPathReturnsContact(t *testing.T) {
	var serverPort int
	srv, c := newServerContact(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(struct {
			Contact *Contact `json:"contact"`
		}{
			Contact: &Contact{name: "peer", ips: map[string]any{}, port: serverPort},
		})
	})
	_ = srv
	serverPort = c.port

	origin := &fakeOrigin{name: "self", ips: map[string]any{"127.0.0.1": nil}, port: 1}
	got, err := c.Ping(origin)
	if err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if got == nil || got.Name() != "peer" {
		t.Fatalf("Ping returned unexpected contact: %#v", got)
	}
}

func TestNewMaps503ToErrPeerBusy(t *testing.T) {
	_, c := newServerContact(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})

	item := &indexus.Item{Collection: "c", Location: "a", Id: "x", Metrics: []float64{1}}
	err := c.New(item, "@", nil)
	if err == nil {
		t.Fatal("New must surface 503 as an error")
	}
	if !errors.Is(err, indexus.ErrPeerBusy) {
		t.Fatalf("New: %v, want ErrPeerBusy", err)
	}
}

func TestRandomDecodesHandlerPayload(t *testing.T) {
	_, c := newServerContact(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/random" {
			t.Fatalf("path=%s want /random", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"random": map[string]any{
				"name": "PeerBBBBBBBBBBBB",
				"ips":  map[string]any{"10.0.0.2": nil},
				"ip":   "10.0.0.2",
				"port": 21001,
			},
		})
	})

	got, err := c.Random(&fakeOrigin{name: "self", ips: map[string]any{"127.0.0.1": nil}, port: 1})
	if err != nil {
		t.Fatalf("Random: %v", err)
	}
	if got == nil || got.Name() != "PeerBBBBBBBBBBBB" {
		t.Fatalf("Random=%v want PeerBBBBBBBBBBBB", got)
	}
}

func TestRandomNullBodyIsNilInterface(t *testing.T) {
	_, c := newServerContact(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"random":null}`))
	})
	got, err := c.Random(&fakeOrigin{name: "self", ips: map[string]any{"127.0.0.1": nil}, port: 1})
	if err != nil {
		t.Fatalf("Random: %v", err)
	}
	if got != nil {
		t.Fatalf("typed-nil Contact leaked as non-nil interface: %#v", got)
	}
}

func TestGetAggregatesRoundTrip(t *testing.T) {
	want := indexus.NewAbelian(5, []float64{5})
	_, c := newServerContact(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/aggregates" {
			t.Fatalf("path=%s want /aggregates", r.URL.Path)
		}
		if got := r.URL.Query().Get("collection"); got != "demo" {
			t.Fatalf("collection=%q", got)
		}
		if got := r.URL.Query().Get("location"); got != "a,b" {
			t.Fatalf("location=%q want a,b", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"aggregates": map[string]*indexus.Abelian{"a": want},
		})
	})

	aggs, err := c.GetAggregates("demo", []string{"a", "b"})
	if err != nil {
		t.Fatalf("GetAggregates: %v", err)
	}
	if aggs["a"] == nil || aggs["a"].Count() != 5 {
		t.Fatalf("aggregates=%v want a=5", aggs)
	}
	if _, ok := aggs["b"]; ok {
		t.Fatal("unowned location must be omitted")
	}
}

func TestWriteEndpointsKeepDistinctWireContracts(t *testing.T) {
	for _, deletion := range []bool{false, true} {
		for _, status := range []int{http.StatusCreated, http.StatusOK, http.StatusServiceUnavailable} {
			t.Run(fmt.Sprintf("delete=%t/status=%d", deletion, status), func(t *testing.T) {
				item := &indexus.Item{Collection: "demo", Location: "aa", Id: "row", RequestID: "stable"}
				_, c := newServerContact(t, func(w http.ResponseWriter, r *http.Request) {
					path, header := "/item", "1"
					if deletion {
						path, header = "/item/delete", ""
					}
					if r.URL.Path != path || r.Header.Get(indexus.HandoffHeader) != header {
						t.Errorf("wire route/header changed: %s %q", r.URL.Path, r.Header.Get(indexus.HandoffHeader))
					}
					var body struct {
						Item *indexus.Item `json:"item"`
						Root string        `json:"root"`
						Via  string        `json:"via"`
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Error(err)
					}
					if body.Item == nil || body.Item.RequestID != "stable" || body.Root != "@" || body.Via != "origin" {
						t.Errorf("write envelope changed: %+v", body)
					}
					w.WriteHeader(status)
				})
				write := c.New
				if deletion {
					write = c.Delete
				}
				err := write(item, "@", indexus.Visited{"origin"})
				switch {
				case status == http.StatusServiceUnavailable:
					if !errors.Is(err, indexus.ErrPeerBusy) {
						t.Fatalf("busy mapping: %v", err)
					}
				case status == http.StatusCreated || deletion:
					if err != nil {
						t.Fatal(err)
					}
				default:
					if err == nil {
						t.Fatal("insert accepted legacy delete-only status")
					}
				}
			})
		}
	}
}
