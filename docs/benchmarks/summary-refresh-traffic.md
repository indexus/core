# Summary refresh traffic and child push

Status: child-push and same-vnode fold are implemented. The table below is the
former all-to-all inventory sweep, kept as the baseline that the push path
replaces. Run `INDEXUS_LONG=1 go test ./cmd/node -run '^TestPeriodicSummaryTraffic$' -count=1 -v`
to confirm idle Update no longer performs inventory fanout.

## Former implementation: full-mesh inventory (baseline)

The fixture uses durable stores and real HTTP nodes. Each node executes Update
once. Depth 1 has 32 records; depth 12 retains those and adds 32 more in another
collection. Bytes are serialized request/response JSON, excluding HTTP overhead.

| Nodes | Depth | Inventory calls | Records transferred | JSON bytes | Calls on unchanged refresh |
|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 0 | 0 | 0 | 0 |
| 4 | 1 | 12 | 96 | 129306 | 12 |
| 4 | 12 | 12 | 192 | 139488 | 12 |
| 8 | 1 | 56 | 224 | 1588902 | 56 |
| 8 | 12 | 56 | 448 | 1612660 | 56 |

A sweep performs N(N-1) remote inventory calls. The current runtime no longer
uses that sweep as the hot path: idle Update must report zero inventory RPCs.
Summary-get / summary-contribute remain bounded by direct children and unique
remote holders, not by record cardinality.

## Implemented protocol

A child publishes its latest absolute contribution after durable changes, with a
coalescing window. A parent replaces the previous contribution, rather than
blindly adding a delta. Intermediate aggregators forward changes promptly with a
shorter window; they do not restart a long sampling interval at every level.

The Indexus alphabet already bounds a geographical parent to 64 direct children.
Each child-to-parent edge therefore uses a one-second minimum interval between
attempts. A durable modification sends immediately when the previous attempt is
at least one second old; otherwise it replaces the pending value and schedules
one send at the edge deadline. A parent that changes after accepting a child
does exactly the same toward its direct parent. It does not wait for another
periodic sampling pass. This bounds traffic received by one parent to 64 calls/s
per active collection in the worst continuously dirty case. Hot collections,
many collections on one node and topology maintenance remain separate limits.

Locality refines that rule:

| Parent placement | Target window | Execution |
|---|---:|---|
| Same vnode | 0 | Fold ancestors into the local post-commit update; no RPC and no extra fsync |
| Same machine, another vnode | 10 ms starting point | Local IPC or in-process dispatch, coalesced to protect CPU |
| Another machine | 1 s | Versioned push with acknowledgement and retained retry |

"Immediate" means that no maintenance tick or one-second timer intervenes. It
must not make the caller wait for remote ancestors. Same-vnode work is bounded by
the maximum location depth and should share the already durable commit. A local
micro-window is still useful: recomputing and locking a hot parent for every
write can cost more than loopback transport.

The causal runtime currently carries vnode, endpoint and durable storage identity
in a holder, but no authenticated physical machine identity. Its executable also
maps one vnode to one machine today. Consequently, only same-vnode and remote are
safe production classifications at present. Equal IP addresses, hostnames or
loopback endpoints are not sufficient evidence of co-location. Supporting the
middle tier requires adding a stable MachineID to placement/activation identity
and covering it with the same validation as the holder. Until then, another
vnode is deliberately treated as remote.

Production acceptance requires:

- Contributions identify their authority generation, region, holder and revision.
  Duplicates and old revisions are ignored; old authority cannot resurrect totals.
- Counts and sums describe disjoint coverage. Splits and handoffs must replace
  coverage atomically or mark the result incomplete, never count both owners.
- The latest unacknowledged value is retained and retried. Newer values may replace
  pending ones. Restart requires durable revision identity or a new validated
  generation and reconstruction from durable records.
- A missing message never means zero. Acknowledged idle edges need only a slower
  reconciliation check; unavailable children leave explicitly stale values.
- Measure freshness at the root, retries, pending edges, bytes, and per-parent
  traffic. A three-second mean is a target under healthy operation, not a deadline
  during partitions or saturation. Float64 sums remain float64, not exact decimals.

## Executable scheduling model

Run `go test ./internal/modelcheck -run '^TestDirectChildSummaryModel$' -count=1 -v`.
Fixed 64-child Indexus tree, perfect clocks, 10 ms links, one insertion per node
during the first second, and a one-second minimum between attempts on each edge.
The first changed value is sent immediately when the edge is idle. Every delivery
is duplicated to exercise revision replacement.
A simplified unconditional three-second resend repairs dropped first messages;
it is not the proposed production acknowledgement protocol.

| Nodes | Mean visibility delay, healthy | All visible since start | Root-edge sends* |
|---:|---:|---:|---:|
| 64 | 485.6 ms | 1000 ms | 63 |
| 4,096 | 1489.0 ms | 2000 ms | 127 |
| 262,144 | 2246.0 ms | 3000 ms | 191 |

*Logical send attempts to the root; duplicate delivery fault injection is not
counted as a second send. These totals cover the run, not one second.
The model does not establish a universal three-second bound: its loss scenario
uses a simplified three-second resend, and real partitions have no finite bound.
Each of the root's 64 edges attempts at most once per second while dirty, giving
the root a 64 calls/s per-collection ceiling under the stated topology.
The write-ramp test applies 350 durable changes at 10 ms intervals on one child:
it emits five absolute values (immediate, once per second, then the final pending
value), and the parent finishes on the exact value 350.

The model tests scheduling, duplicates and first-message loss only. It does not
validate runtime integration, sustained load, real network latency, deletions,
restarts, membership changes, authority transfer or numerical precision.

## Change measurement

The inventory table above is a historical baseline. Production now ships the
versioned child-push path, same-vnode post-commit fold, and parent poll of
direct children. The LONG traffic test asserts zero inventory RPCs on refresh
and idle Update. MachineID / same-machine 10 ms windows remain unwired.
