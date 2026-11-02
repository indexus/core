# Distributed runtime

The executable uses only the causal runtime described in
[causal-topology.md](causal-topology.md). No metadata quorum is needed for a local
write, ADD, anti-entropy exchange or authority handoff.

## Start and join

Go 1.26 is the current module requirement. Create a new development cluster once:

```sh
go run ./cmd/node -createCluster -name AAAAAAAAAAAAAAAB -cluster demo -storage .data/a -advertise 127.0.0.1 -p2pPort 21000
```

Join through an existing peer:

```sh
go run ./cmd/node -name AAAAAAAAAAAAAAAC -cluster demo -storage .data/b -advertise 127.0.0.1 -p2pPort 21001 -monitoringPort 19001 -topology http://127.0.0.1:21000
```

`-topology` now supplies bootstrap/anti-entropy peers for this mode, not a global
metadata authority. Discovery does not publish an activation. A shadow node can
receive handoff controls before becoming client-ready.

## Storage and restart

Keep `<storage>.causal.db` and `<storage>.causal-identity.json`. The identity file
binds the configured vnode to the disk incarnation before client service starts.
Restart with the same `-name` and endpoint (or the same persisted node certificate,
which retains the name). An automatically generated name is not recovered from
the data disk by the CLI. A changed endpoint requires explicit MOVE.
An empty replacement database cannot inherit that identity. Corrupt files are
errors, never instructions to reset state. Restoring or cloning an old live disk
while another copy still serves is outside the single-incarnation failure model.

Existing `<storage>.data.db` or `<storage>.consensus` prevents creation of a fresh
causal store at that prefix. There is no automatic quorum-data converter. Preserve
the old files and use a reviewed offline migration; do not point a new empty
runtime at an old data set and call that recovery.

## Move a host

Start the receiving host with the **same vnode name**, a new storage path and a
new endpoint, plus `-moveFrom http://old-host:p2pPort`. The receiver stages bytes,
the source fences and transfers its grants, and a durable placement successor
activates the new disk. Repeat the same request after an ambiguous result. The
old host can forward stale requests and must not be destroyed before success.

MOVE keeps the logical active set unchanged. There is no `SoftLeave` API. Opt-in `-coldCompaction` performs bounded quiet pair folds with intake sealing,
survivor pins, durable handoffs and a witnessed causal retirement. Retired
endpoints keep forwarding; no host is shut down. General balloon ADD/MOVE/packing
execution remains unwired. See [cold reconfiguration](cold-reconfiguration.md).
W1 remains `ErrNotWired`.

## Causal-only API

There is no legacy runtime switch, quorum runtime or in-memory/WAL fallback.
`NewNode(settings, contactFactory, bootstraps)` creates a facade;
`EnableCausalCluster(service)` attaches its durable engine. Before attachment,
data APIs return `ErrNotReady`. `NewSettings` takes name, port, job delay and
delegation threshold; the former cache expiration parameter is removed.

All authority handoffs use `/cluster/`. The old `/copy`, `/transfer`, `/leave`,
`/queue`, `/checkpoint` and snapshot management endpoints are removed, together
with their S3 dependencies. The `-archive`, `-leaveTimeout`, `-topologyMode` and
`-legacyRuntime` flags are removed. Stopping a process preserves its vnode state
for restart and does not perform physical host drain or automatic termination.
Pure historical kernel models remain regression tests of local statements.

## Limits

The protocol handles crash-recovery peers, not Byzantine participants. Enable
node authentication and TLS for the intended deployment. Proof/fence compaction,
automatic disk failover, user-data replication and logical REMOVE are not supplied
by topology convergence. Queries refuse unavailable shards instead of inventing
complete answers. See [verification.md](verification.md) for measured coverage.
