# Indexus Core

<a href="https://github.com/indexus/go-indexus-core/blob/master/LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="License"/></a> <a href="https://discord.gg/EXuGtcDgaS"><img src="https://img.shields.io/discord/1235219716738519080?logo=discord&logoColor=white" alt="Discord"/></a>

The Go node of Indexus. Indexus projects a space onto one binary tree: nodes,
collections, zones and items all have a 96-bit address. A node serves the zones
closest to its own address (`Owner(zone) = argmin XOR(zone, V_active)`), and the
client walks the same tree.

Topology is a convergent CRDT; the right to acknowledge a write moves only
with durable authority-transfer certificates, so a stale route never grants
write permission. Data disks are not replicated by the topology protocol.

## Layout

| Path | Role |
| --- | --- |
| `cmd/node`, `internal/app/node` | Node process: configuration, `check`, `init`, `serve`, `move` |
| `cmd/issuer`, `cmd/provisioner` | Identity issuer and process orchestration |
| `cmd/gateway` | Same-origin HTTPS/HTTP3 entry point (Go 1.26, quic-go) |
| `indexus` | Node runtime: items, zones, reads, writes, summaries, maintenance |
| `internal/tree` | Address algebra: IDs, zone keys, regions, View/Owner, XOR trie |
| `internal/protocol` | Capacity, plans, handoff and forwarding rules, without I/O |
| `internal/causal` | Topology CRDT and authority facts |
| `internal/storage` | Durable data, fences, retry receipts, local commits |
| `internal/mesh` | Peer exchanges, handoffs and recovery |
| `internal/adapter` | HTTP, mesh transport, TLS, issuer, provisioner, logs |
| `internal/modelcheck`, `internal/simulation` | Bounded state search and controlled-network runs |
| `ops/` | Example config, local mesh, AWS deployment |
| `tools/localdata` | Offline export/import of a stopped node's records |
| `scripts/perf` | Go suite of the `indexus-perf/1` measurements |

Dependency boundaries between these layers are checked by
`internal/architecture`.

## Run a node

Go 1.26 or newer. Adapt [ops/config/node.json](ops/config/node.json) (paths,
issuer, network identity); the issuer must be running first.

```sh
go build -o indexus-core ./cmd/node
./indexus-core check -config node.json
./indexus-core init  -config node.json   # create a new cluster, once
./indexus-core serve -config node.json   # normal start and restart
```

A joining node sets `network.bootstrap` and runs `serve` directly, without
`init`. `move -from http://old-host:21000 -config receiver.json` moves an
existing vnode. Keys, certificates and the causal disk identity must be kept.
Unknown configuration fields stop startup. Field semantics:
[production configuration](docs/production-configuration.md).

Local mesh: `./ops/local/mesh_up.sh`. AWS lab: `./ops/deploy/scripts/deploy.sh`.
The ops UI and the data loaders live in the sibling `dashboard` repository.

## HTTP surface

- Peer and client port (default 21000): `/item`, `/item/delete`, `/set`,
  `/sets`, `/records`, `/content`, `/children`, `/aggregates`, `/ping`,
  `/neighbors`, `/random`, and `/cluster/` for the mesh.
- Monitoring port (default 19000, loopback): `/health`, `/status`,
  `/acknowledged`, `/registered`, `/routing`, `/ownership`, `/count`,
  `/autoscale`.

The `/sets` block format is [IXB2](docs/protocol/wire-block.md).

## Tests

```sh
go vet ./...
go test ./...
```

The protocol specification, its named invariants and the tests that prove
them are in [docs/protocol](docs/protocol/README.md); the documentation index
is [docs/README.md](docs/README.md).

## License

[MIT](LICENSE). Contact: [contact@indexus.io](mailto:contact@indexus.io).
