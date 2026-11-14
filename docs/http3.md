# HTTP/3

The production node serves standard HTTP, or HTTPS with HTTP/1.1 and HTTP/2
when `network.tls_directory` is set. It does not import the QUIC stack or
advertise HTTP/3. Caddy handles HTTP/3 on the public production domain.
The standalone gateway below is optional edge tooling. It is its own Go module
(`gateway/go.mod`, module `github.com/indexus/go-indexus-core/gateway`): the
node's module requires no QUIC stack (quic-go, qpack, x/crypto, x/net, x/text
are the gateway's alone), and `go test ./...` from `core/` does not build it.
The gateway imports nothing from the node's module.

## Dashboard entry point

From the core repository:

```sh
cd gateway && go run . -listen 127.0.0.1:5443 \
  -upstream http://127.0.0.1:5173 \
  -cert /path/to/server.crt -key /path/to/server.key
```

Open `https://localhost:5443`. Supply a certificate trusted by the browser,
with a SAN matching the hostname. Local tests can use a leaf certificate from
an already trusted local development CA. The command does not install a CA.
Production requires the corresponding TCP and UDP port to be reachable.

The entry point proxies the existing dashboard, including its peer gateway.
`X-Indexus-Transport` reports the protocol of the incoming request. HTTP/3 is
negotiated by the client; a first browser visit may use HTTP/2 before Alt-Svc
has been learned. TCP fallback remains available if UDP is blocked.

The dashboard gateway's upstream and the currently running plaintext peers
remain HTTP/1.1. The Go mesh client retains its pooled HTTP/HTTPS transport
(HTTP/2 when negotiated); this change does not switch inter-node RPC clients
to QUIC or claim end-to-end HTTP/3. HTTP/3 is enabled only on the edge gateway, not the node. No live dataset is restarted or migrated automatically.

Reverse-proxy request contexts propagate HTTP/3 stream cancellation to the
upstream. There is no application retry of writes or 0-RTT write replay.
Authentication, zone ownership, aggregation and P2P convergence use the same
handlers on all transports. The dashboard entry point is not a validator.

## Verification

```sh
(cd gateway && go test -race ./...)
go test -race ./internal/adapter/http/p2p ./internal/adapter/meshhttp
```

Tests use real UDP/QUIC connections, validated test certificates, HTTP/2
fallback, a blocked UDP port, and cancellation through a reverse proxy. They
verify that canceling one HTTP/3 request releases its upstream while subsequent
requests still work on the connection. They do not establish a WAN speedup.
