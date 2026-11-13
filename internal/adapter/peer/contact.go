package peer

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	indexus "github.com/indexus/go-indexus-core/indexus"
	"github.com/indexus/go-indexus-core/internal/auth"
)

var HttpClient = &http.Client{
	Timeout: 2 * time.Second,
	Transport: &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          512,
		MaxIdleConnsPerHost:   128,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   2 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		// /sets gzips large answers for browsers. Between nodes it would cost
		// CPU on both ends of a link that is usually local.
		DisableCompression: true,
	},
}

var OutboundBearer string

func withAuth(req *http.Request) {
	if OutboundBearer != "" {
		req.Header.Set("Authorization", "Bearer "+OutboundBearer)
	}
}

type Contact struct {
	name string
	id   []byte
	ips  map[string]any
	ip   string
	port int
	cert *auth.NodeCert
}

func (c *Contact) MarshalJSON() ([]byte, error) {
	type Alias struct {
		Name string         `json:"name"`
		IPs  map[string]any `json:"ips"`
		IP   string         `json:"ip"`
		Port int            `json:"port"`
		Cert *auth.NodeCert `json:"cert,omitempty"`
	}
	return json.Marshal(&Alias{
		Name: c.name,
		IPs:  c.ips,
		IP:   c.ip,
		Port: c.port,
		Cert: c.cert,
	})
}

func (c *Contact) UnmarshalJSON(data []byte) error {
	type Alias struct {
		Name string         `json:"name"`
		IPs  map[string]any `json:"ips"`
		IP   string         `json:"ip"`
		Port int            `json:"port"`
		Cert *auth.NodeCert `json:"cert,omitempty"`
	}
	aux := &Alias{}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	c.name = aux.Name
	c.ips = aux.IPs
	c.ip = aux.IP
	c.port = aux.Port
	c.cert = aux.Cert
	id, err := indexus.DecodeVnodeID(aux.Name)
	if err != nil {
		return fmt.Errorf("contact: %w", err)
	}
	c.id = id
	return nil
}

func NewContact(name string, ips map[string]any, port int) indexus.Contact {
	id, _ := indexus.DecodeVnodeID(name) // nil for a malformed name: never routed
	c := &Contact{
		name: name,
		id:   id,
		ips:  ips,
		port: port,
	}

	for ip := range ips {
		if ip != "" {
			c.ip = ip
			break
		}
	}
	return c
}

func NewContactWithCert(name string, ips map[string]any, port int, cert *auth.NodeCert) indexus.Contact {
	c := NewContact(name, ips, port).(*Contact)
	c.cert = cert
	return c
}

func (c *Contact) Cert() *auth.NodeCert { return c.cert }

func (c *Contact) SetCert(cert *auth.NodeCert) { c.cert = cert }

func (c *Contact) ID() []byte {
	return c.id
}

func (c *Contact) Name() string {
	return c.name
}

func (c *Contact) IPs() map[string]any {
	return c.ips
}

func (c *Contact) Port() int {
	return c.port
}

func (c *Contact) IP() string {
	return c.ip
}

func (c *Contact) Host() string {
	ip := c.ip
	if ip == "" {
		for candidate := range c.ips {
			if candidate != "" {
				ip = candidate
				break
			}
		}
	}
	return fmt.Sprintf("%s@%s|%d", c.name, ip, c.port)
}

func (c *Contact) Ping(origin indexus.Contact) (indexus.Contact, error) {
	ips := c.ips
	if len(ips) == 0 && c.ip != "" {
		ips = map[string]any{c.ip: nil}
	}
	for ip := range ips {
		if ip == "" {
			continue
		}
		contact, err := c.ping(origin, ip)
		if err != nil {
			continue
		}
		return contact, nil
	}
	return nil, fmt.Errorf("no hosts found from ips and port provided")
}

func (c *Contact) ping(origin indexus.Contact, ip string) (indexus.Contact, error) {
	parsedIP := net.ParseIP(c.ip)

	if parsedIP != nil && parsedIP.To4() == nil {
		ip = fmt.Sprintf("[%s]", ip)
	}

	url := fmt.Sprintf("http://%s:%d/ping", ip, c.port)
	originPeer := &Contact{
		name: origin.Name(),
		ips:  origin.IPs(),
		port: origin.Port(),
	}
	if oc, ok := origin.(interface{ Cert() *auth.NodeCert }); ok {
		originPeer.cert = oc.Cert()
	}
	reqBody := struct {
		Origin *Contact `json:"origin"`
	}{
		Origin: originPeer,
	}

	jsonData, err := json.Marshal(reqBody)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequest(http.MethodPost, url, bytes.NewBuffer(jsonData))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	withAuth(req)

	resp, err := HttpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("ping %s: unexpected status %d", url, resp.StatusCode)
	}

	var respBody struct {
		Contact *Contact `json:"contact"`
	}
	decoder := json.NewDecoder(resp.Body)
	if err := decoder.Decode(&respBody); err != nil {
		return nil, err
	}

	contact := respBody.Contact
	contact.ips[ip] = nil
	contact.ip = ip

	return contact, nil
}

func (c *Contact) Neighbors(origin indexus.Peer) ([]indexus.Contact, error) {
	var body struct {
		Neighbors []*Contact `json:"neighbors"`
	}
	if err := c.readDiscovery("neighbors", origin, &body); err != nil {
		return nil, err
	}

	for _, neighbor := range body.Neighbors {
		if neighbor.Name() == c.Name() {
			neighbor.ip = c.ip
		}
	}

	return indexus.ConvertToContactSlice(body.Neighbors), nil
}

func (c *Contact) Random(origin indexus.Peer) (indexus.Contact, error) {
	// Handler writes {"random": {...}}; a missing/null body must be a true
	// nil interface, not a typed (*Contact)(nil), or callers panic on .Name().
	var body struct {
		Random *Contact `json:"random"`
	}
	if err := c.readDiscovery("random", origin, &body); err != nil {
		return nil, err
	}
	if body.Random == nil {
		return nil, nil
	}
	return body.Random, nil
}

func (c *Contact) Get(collection string, location string, deep bool, via indexus.Visited, refresh bool) (indexus.Contact, *indexus.Set, error) {
	// Inter-node reads use the same /sets protocol as browser clients so the
	// two paths cannot diverge. A peer is asked for IXB2 with float64 metrics:
	// a relayed zone then keeps its count and every metric as the owner holds
	// them, whatever the number of hops. A node that predates IXB2 ignores
	// both parameters and answers v1, for which envelope=1 still carries the
	// owner redirects of deep=false.
	rawURL := c.endpoint(fmt.Sprintf("/sets?collection=%s&location=%s&deep=%t&envelope=1&format=block&metrics=f64",
		url.QueryEscape(collection), url.QueryEscape(location), deep))
	if s := via.String(); s != "" {
		rawURL += "&via=" + url.QueryEscape(s)
	}
	if refresh {
		rawURL += "&refresh=true"
	}
	req, err := http.NewRequest(http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, nil, err
	}
	withAuth(req)
	resp, err := HttpClient.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, nil, fmt.Errorf("error code: %d", resp.StatusCode)
	}

	buf := new(bytes.Buffer)
	if _, err := buf.ReadFrom(resp.Body); err != nil {
		return nil, nil, err
	}
	payload := buf.Bytes()

	var redirects []indexus.SetsRedirect
	var entries map[string]*indexus.Abelian
	contentType, _, _ := strings.Cut(resp.Header.Get("Content-Type"), ";")
	if strings.TrimSpace(contentType) == indexus.SetsBlockContentType {
		block, err := indexus.DecodeSetsBlock(payload)
		if err != nil {
			return nil, nil, err
		}
		redirects, entries = block.Redirects, block.Entries()
	} else {
		var body []byte
		var isEnv bool
		redirects, body, isEnv, err = indexus.DecodeSetsEnvelope(payload)
		if err != nil {
			return nil, nil, err
		}
		if !isEnv {
			body = payload
		}
		if len(body) > 0 {
			if entries, err = indexus.DecodeSetsBinary(body, 4); err != nil {
				return nil, nil, err
			}
		}
	}

	var contact indexus.Contact
	for _, r := range redirects {
		if r.Location != location || r.Name == "" || r.Port <= 0 {
			continue
		}
		contact = NewContact(r.Name, map[string]any{r.IP: nil}, r.Port)
		break
	}
	if len(entries) == 0 {
		return contact, nil, nil
	}
	set := indexus.NewSet()
	for key, value := range entries {
		set.Put(key, value)
	}
	return contact, set, nil
}

func (c *Contact) Children(collection, parent string) (map[string]*indexus.ChildEntry, error) {
	rawURL := c.endpoint("/children?collection=" + url.QueryEscape(collection) + "&location=" + url.QueryEscape(parent))
	var body struct {
		Children map[string]json.RawMessage `json:"children"`
	}
	if err := c.readJSON(rawURL, &body); err != nil {
		return nil, err
	}
	out := make(map[string]*indexus.ChildEntry, len(body.Children))
	for loc, raw := range body.Children {
		entry := &indexus.ChildEntry{}
		var stub struct {
			Count        int            `json:"count"`
			RedirectName string         `json:"redirect_name"`
			RedirectIP   string         `json:"redirect_ip"`
			RedirectPort int            `json:"redirect_port"`
			RedirectIPs  map[string]any `json:"redirect_ips"`
		}
		if err := json.Unmarshal(raw, &stub); err != nil {
			return nil, err
		}
		entry.Abelian = indexus.NewAbelian(stub.Count, nil)
		entry.RedirectName = stub.RedirectName
		entry.RedirectIP = stub.RedirectIP
		entry.RedirectPort = stub.RedirectPort
		entry.RedirectIPs = stub.RedirectIPs
		out[loc] = entry
	}
	return out, nil
}

// GetAggregates asks a peer for SoT summaries of locations it owns. Answering
// is a claim of ownership — the only source allowed to write a parent stub.
func (c *Contact) GetAggregates(collection string, locations []string) (map[string]*indexus.Abelian, error) {
	if len(locations) == 0 {
		return map[string]*indexus.Abelian{}, nil
	}
	rawURL := c.endpoint("/aggregates?collection=" + url.QueryEscape(collection) + "&location=" + url.QueryEscape(strings.Join(locations, ",")))
	var body struct {
		Aggregates map[string]*indexus.Abelian `json:"aggregates"`
	}
	if err := c.readJSON(rawURL, &body); err != nil {
		return nil, err
	}
	if body.Aggregates == nil {
		return map[string]*indexus.Abelian{}, nil
	}
	return body.Aggregates, nil
}

func (c *Contact) New(item *indexus.Item, root string, via indexus.Visited) error {
	return c.writeItem("/item", item, root, via)
}
func (c *Contact) Delete(item *indexus.Item, root string, via indexus.Visited) error {
	return c.writeItem("/item/delete", item, root, via)
}

func (c *Contact) writeItem(path string, item *indexus.Item, root string, via indexus.Visited) error {
	url := c.endpoint(path)
	body := struct {
		Item *indexus.Item `json:"item"`
		Root string        `json:"root"`
		Via  string        `json:"via,omitempty"`
	}{
		Item: item,
		Root: root,
		Via:  via.String(),
	}

	jsonData, err := json.Marshal(body)
	if err != nil {
		return err
	}

	req, err := http.NewRequest(http.MethodPost, url, bytes.NewBuffer(jsonData))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	if path == "/item" {
		req.Header.Set(indexus.HandoffHeader, "1")
	}
	withAuth(req)

	resp, err := HttpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusServiceUnavailable {
		return indexus.ErrPeerBusy
	}
	if resp.StatusCode != http.StatusCreated && (path != "/item/delete" || resp.StatusCode != http.StatusOK) {
		return fmt.Errorf("error code: %d", resp.StatusCode)
	}

	return nil
}

// endpoint preserves the peer protocol's literal IP and query formatting.
func (c *Contact) endpoint(path string) string {
	ip := c.ip
	if parsed := net.ParseIP(ip); parsed != nil && parsed.To4() == nil {
		ip = fmt.Sprintf("[%s]", ip)
	}
	return fmt.Sprintf("http://%s:%d%s", ip, c.port, path)
}

func (c *Contact) readDiscovery(path string, origin indexus.Peer, out any) error {
	url := c.endpoint("/" + path + "?origin=" + origin.Name())

	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return fmt.Errorf("error creating request: %s", err.Error())
	}
	withAuth(req)

	resp, err := HttpClient.Do(req)
	if err != nil {
		return fmt.Errorf("error making request: %s", err.Error())
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("error code: %d", resp.StatusCode)
	}

	return json.NewDecoder(resp.Body).Decode(out)
}

func (c *Contact) readJSON(rawURL string, out any) error {
	req, err := http.NewRequest(http.MethodGet, rawURL, nil)
	if err != nil {
		return err
	}
	withAuth(req)
	resp, err := HttpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("error code: %d", resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
