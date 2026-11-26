# Placement of a new vnode and machine resources

**Status: integrated on main, revised 2026-11-26. The resource reserve and
shared dashboard below are locally tested; not yet qualified on AWS.** Code: `internal/autoscale/placement.go` (`Place`),
`internal/adapter/provisioner/placement.go`, `cmd/experiment/agent.go`
(`GET /facts`), `ops/experiment/elastic/facts.sh` and `spawn.sh`,
`internal/app/node/main.go` (monitoring before the join).

A scale-up adds a vnode (an address). Its XOR address is chosen by the donor
(`PreferNear`); this document is only about the **machine** that hosts it.
Until now the hook took the machine with the most free slots.

The [AWS diagnosis](../benchmarks/aws-resource-direct-2026-11-26.md) identifies
remaining gaps between this admission policy and actual scale triggering.
The [P2P and virtualization comparison](../research/p2p-vnodes-and-physical-elasticity.md)
proposes host-level coordination and shared migration budgets; these proposals
are not yet implemented by the current policy.

## Why

Receiving a transfer is not free. For the whole join the receiving machine
pays CPU, writer time and disk I/O, on top of the writes the new vnode starts
to serve after about half a second.

Measured on AWS on 2026-11-26 (i4i.xlarge, 4 vCPU, 2 slots per machine): two
machines that each hosted two *receiving* vnodes at the same time reached 87 %
and 89 % host CPU, while the older donor machines stayed at 28-49 %.
Throughput collapsed. The cap of 32 machines was not reached and three spare
machines were up, empty. The slot count could not see any of this.

## What established systems do

Read on 2026-11-26. "Adopts" is what Indexus takes; the numbers are those of
the cited pages and may differ between versions.

| System | Rule | What Indexus adopts |
| --- | --- | --- |
| Cassandra | Outbound streaming is capped per node (`stream_throughput_outbound`, 200 Mbps when unset). The operations guide advises against adding several nodes at once and asks for two minutes between node starts. | One join at a time per machine. A rate cap on the transfer itself is not adopted yet (open point 1). |
| ScyllaDB (tablets) | One load balancer plans all migrations, moves tablets from more used to less used nodes by disk use, balances shards inside a node, and aims to keep streaming busy without overloading nodes. Several nodes may be added in parallel. | The target is chosen by the load of the machine, and a move inside a machine is a legitimate choice (`local`). I did not find the per-shard concurrency number in the pages read. |
| CockroachDB | A store 92.5 % full is no rebalance target, 95 % full receives nothing and is drained. Snapshots are rate limited (`kv.snapshot_rebalance.max_rate`, 32 MiB/s) and a store limits the snapshots it accepts at once. Load rebalancing acts only beyond a deviation from the mean (CPU 0.1, range count 0.05). | A fullness floor excludes a target; incoming transfers are bounded per receiver; a threshold with a margin rather than "strictly least loaded". |
| TiKV / PD | Store limit: a token bucket per store for `add-peer` and for `remove-peer`, per minute. `max-snapshot-count` (64) bounds what one store sends or receives at once. Above `low-space-ratio` (0.8 used) a store receives no data. Hot-region moves have their own small limit (4) and need a region to stay hot for minutes. | Per-machine bound on incoming joins, separate from the global rate (the provisioner cooldowns). A space ratio excludes a target. Heat must be sustained before acting: Indexus already has it on the donor (`PressureHold`, the write EWMA with its 15 % deadband). |
| FoundationDB | Relocations are bounded per source and per destination server (`RELOCATION_PARALLELISM_PER_SOURCE_SERVER`, `..._PER_DEST_SERVER`) and globally. A destination team must have free space above a pivot (the median, clamped between 5 % and 30 % free). Moves in flight count as load of the destination. | A join in flight counts against the machine (`Receiving`, and a machine just chosen is remembered for 15 s). Free space is a condition of the target, not a score. |
| Kafka | Reassignment traffic is throttled on the sending and on the receiving broker (`leader.replication.throttled.rate`, `follower.replication.throttled.rate`), chosen above the write rate and below what leaves room for clients. | The receiving side pays too: the budget is on the target. Same open point 1 for the rate. |

Shared principles, each checked against at least two of the systems above:

1. **Bound the incoming transfers per receiver.** TiKV store limit and
   `max-snapshot-count`, FoundationDB per-destination parallelism, CockroachDB
   snapshot reservation, Cassandra's one node at a time.
2. **Throttle the transfer so that foreground keeps headroom.** Cassandra,
   CockroachDB, Kafka, TiKV (`snap-io-max-bytes-per-sec`). Kafka states the
   bound on both ends.
3. **Exclude a target under a fullness floor** instead of only ranking it
   lower. CockroachDB 92.5 %/95 %, TiKV 0.8, FoundationDB pivot.
4. **Judge the physical unit that pays.** CockroachDB and TiKV reason per
   store, FoundationDB per storage server, ScyllaDB per node then per shard.
   None judges the logical range alone.
5. **Count work in flight as load of the target.** FoundationDB in-flight
   penalties, TiKV pending peers.
6. **Hysteresis.** CockroachDB deviation thresholds, TiKV hot-region cache
   hits, FoundationDB's minimum gap before a move.

One assumption of the brief is **not** confirmed as a general rule: "prefer
adding empty capacity over loading a busy machine". These systems place on the
least loaded eligible store; an empty store wins because it is the least
loaded, not because it is empty. Indexus prefers an empty machine for its own
reason: the measured cost of a join.

## The Indexus policy

### Facts

Each machine agent answers `GET /facts`:

| Fact | Source |
| --- | --- |
| `running`, `free` | the agent's slots, as `/count` |
| `cpu_pct` | Maximum of summed vnode CPU and whole-host CPU when `/proc/stat` is available. I/O wait and steal count as unavailable capacity. `host_cpu_ok` explicitly distinguishes the scope. |
| `receiving` | vnodes whose `/metrics` says `"joining": true`, plus live vnodes with no CPU reading yet (just started, or an old node that does not answer while it joins) |
| `vnodes` | their names, to find the donor's machine |
| `mem_free_pct`, `disk_free_pct` | `autoscale.SampleResources` on the slot directory: the collector the node uses |
| `cores` | `runtime.NumCPU()` |

The agent collects resource facts separately from the experiment fleet observer. `handoffs.open` counts the *donor's* operations, so
it does not say who receives; `autoscale.pressure` exists only when autoscale
ticks. The node now says it directly: `joining` is true from the start of its
join until the join has returned (`Node.Joining`).

### Decision

`autoscale.Place(machines, donorVNode, canBoot)` is pure. It returns a kind, a
machine and a one-line reason. A machine is a **target** when it has a free
slot, no vnode still joining, enough disk and memory, and
`cpu_pct + receiver budget <= 60`.

In order:

1. `local`: the donor's machine is a target. The donor is hot by definition,
   so this passes only on a machine that keeps headroom with the receiver.
2. `new`: an empty machine that is a target (the warm spares).
3. `existing`: the least loaded other target.
4. Otherwise, while a machine can still boot: `new` with no machine. The hook
   boots one and fails the request; the donor asks again (it already does so
   when there is no free slot).
5. At the machine cap, refuse the spawn if no admissible machine exists.
   A quota or budget limit never authorizes bypassing resource admission.

Two exceptions. If any agent reports no CPU (an old agent), the old rule
applies to all: most free slots (`slots`). If an *empty* machine is already
under its disk or memory floor, one more would be no better, so step 4 is
skipped. This is the case of a local run on a laptop with a full disk.

### Constants

| Constant | Value | Why | Status |
| --- | --- | --- | --- |
| `receiverCores` | 1.75 cores | two receivers on 4 vCPU used 87-89 %, about 1.75 cores each. It includes the writes the new vnode takes over, which land on the target too. | one measurement |
| `targetCPUMaxPct` | 60 % | retain burst and transfer headroom | control target, not a hard cap |
| `maxReceiversPerMachine` | 1 | two at once is what saturated the machines | one measurement |
| `targetDiskMinFreePct` | 40 % | the node's own `DiskMinFreePct`: lower, the new vnode would ask for a scale-up at once | aligned with the node |
| `targetMemMinFreePct` | 40 % | 100 minus the node's `MemRefusePct`: lower, the new vnode would refuse writes | aligned with the node |
| `placementMemory` | 15 s | a machine just chosen counts as receiving until its agent shows the vnode | assumed |
| CPU window | 10 s | sees a join start, ignores one commit burst | assumed |

On 4 vCPU the budget is 43.75 %, so a machine is a target up to 16.25 % CPU. In
the measured run the donors at 28-49 % would mostly not have been targets and
the three spares would have been used first. On 8 vCPU the limit is 38.125 %. This conservative estimate can prevent packing even when steady-state foreground would fit; do not lower it without measuring and pacing transfers.

### Wiring

```
vnode under pressure -> POST /v1/scale (requester_id, prefer_near)
provisioner: facts.sh -> one JSON line per agent
             autoscale.Place -> kind, machine, reason
             spawn.sh with INDEXUS_PLACE_KIND / _AGENT / _REASON / _MACHINES
                             INDEXUS_PLACE_CAP_AGENT / _CAP_REASON
spawn.sh:    warm pool as before, then POST <agent>/spawn
```

`spawn.sh` preserves the chosen target even when the inventory changes between
planning and application. If that target disappears, the spawn fails and is
retried; it is never replaced by an unchecked slot. Without resource facts the
slot-count experiment mode remains available, but cannot qualify a CPU target.

### Ready capacity as a resource percentage

`-readyReservePct` (AWS `READY_RESERVE_PCT`, initial default 15) asks to keep
receiver offers equivalent to that percentage of the fleet's observed CPU:

```
used_cores = sum(machine_cores * cpu_pct / 100)
wanted_offers = ceil(used_cores * reserve_pct / 100 / receiverCores)
deficit = max(0, wanted_offers - ready_offers)
```

One admissible machine supplies **one** immediate offer, even if it has five
free process slots. An occupied machine can supply one too if all admission
checks pass. The target just promised to the current spawn and recent target
reservations are excluded. Missing CPU, RAM or disk facts make this calculation
unknown, falling back to the existing slot reserve mode; that fallback must be
reported, not interpreted as proof of resource headroom. The chosen-target
admission checks themselves are unchanged.

The hook subtracts accepted boot reservations once, then respects the common
budget, quota and operator ceiling. A boot is future supply, not ready supply.
When all facts are available this replaces the old free-slot ratio, including
its minimum fixed spare count. It does not alter donor `SCALE-1` or authority.
The reserve is refreshed on spawn requests, not by an independent idle daemon;
a fully idle fleet does not continuously replenish its pool. Fifteen percent
is a configurable starting hypothesis, not a measured optimum.

### Shared experiment view

See [the dashboard contract](../../ops/experiment/dashboard/README.md) and
[the resource simulation](../benchmarks/resource-sizing-2026-11-26.md).
`/facts` now distinguishes whole-host CPU availability and publishes
`receiver_ready` from the admission predicate itself. The renderer does not
copy the admission constants. Node `writes.applied` counts new durable
applications at the holder; entry ACKs and holder retry responses are different
counters. The fleet observer is independent of the pinned load generator.

The reason is logged by the provisioner (`placement decided`), written to
`machines.log` by the hook (`place=… chosen=… why=…`), and served by
`GET /v1/placement`: decisions and applications counted by kind, and the last
32 decisions.

### Monitoring before the join

`clusterBoot.Start` is split into `Open` (store, membership, vnode enabled)
and `Join`. The monitoring server now starts between the two. A vnode that
already acknowledges writes is visible, reports `joining`, and the agent's
`/spawn` returns at launch instead of after the join (it used to wait up to
120 s while the callers time out at 15 s and 60 s). `/health` still answers
503 until the vnode is active, and `/spawn?wait=ready` still waits for
`client_ready`.

The background jobs (maintenance, summary reconcile, autoscale tick) still
start after the first join attempt. What blocks moving them:

- `Resume` and `Rebalance` would run next to the *first* join attempt. Today
  they only run next to a join after it timed out once (`keepJoining`), so the
  combination exists but is rare, and I could not run the lab test here.
- On a failed start the jobs would have to be cancelled; that path has no test.
- The gain is small for placement: a joining vnode's autoscale holds anyway
  while its transfers progress (`holdAutoscaleForTransfers`).

## Open points

1. **No rate cap on the transfer.** Every system above throttles the stream;
   Indexus bounds only how many joins a machine receives. A byte-rate cap alone would not bound foreground CPU or make
   `receiverCores` a guarantee. CPU and disk budgets must cover both endpoints.
2. **The constants rest on one run.** `receiverCores` should be measured per
   machine size, and separately for the transfer and for the foreground share.
3. **The donor's cost is not budgeted.** A donor serving two joiners pays
   twice. SCALE-1 limits a vnode to one scale-up in flight, but two vnodes of
   one machine can each be a donor.
4. **Demand signal.** `AutoscaleTick` passes `Queue: 0` and `Service.Demand`
   counts writes applied or refused at the cap. A saturated vnode applies
   fewer writes, so its measured demand falls when the real demand rises.
   Not changed here.
5. **A new machine that never comes.** While a boot is possible the request
   waits. If EC2 refuses every launch while the cap leaves room, the launch
   is retried (the stamps expire after 180 s) and the request is never
   placed: nothing falls back to a busy machine in that case.
6. **Local runs.** All simulated machines share one host: each agent reports
   its own vnodes' CPU against all the host's cores, and the same disk.
7. **Direct EC2 mode** (`-launchTemplate` without `-localDir`) starts one
   instance per vnode and is not concerned.
8. **ScyllaDB's per-shard migration limit** was not found in the pages read;
   the row above is limited to what they state.

## Sources

- Cassandra, streaming: https://cassandra.apache.org/doc/4.0/cassandra/new/streaming.html
- Cassandra, topology changes: https://cassandra.apache.org/doc/4.1/cassandra/operating/topo_changes.html
- Cassandra (DataStax 2.1 guide), adding nodes: https://docs.datastax.com/en/cassandra-oss/2.1/cassandra/operations/ops_add_node_to_cluster_t.html
- ScyllaDB, tablets: https://docs.scylladb.com/manual/stable/architecture/tablets
- ScyllaDB, topology over Raft (load balancer, migration stages): https://github.com/scylladb/scylladb/blob/master/docs/dev/topology-over-raft.md
- ScyllaDB, how tablets work: https://www.scylladb.com/2024/06/17/how-tablets
- ScyllaDB, tablets questions: https://www.scylladb.com/2025/06/24/scylladb-tablets-answering-your-top-questions/
- CockroachDB, replication layer: https://docs.cockroachlabs.com/docs/stable/architecture/replication-layer
- CockroachDB, cluster settings v23.1: https://docs.cockroachlabs.com/docs/v23.1/cluster-settings
- CockroachDB, Raft snapshots tech note: https://go-mod-viewer.appspot.com/github.com/cockroachdb/cockroach@v20.2.0-alpha.1+incompatible/docs/tech-notes/raft-snapshots.md
- TiDB, store limit: https://docs.pingcap.com/tidb/dev/configure-store-limit/
- TiDB, PD configuration v5.4: https://docs-archive.pingcap.com/tidb/v5.4/pd-configuration-file/
- FoundationDB, data distributor internals: https://github.com/apple/foundationdb/blob/main/design/data-distributor-internals.md
- FoundationDB, data distribution and movement: https://github.com/apple/foundationdb/wiki/Data-Distribution-and-Movement
- Kafka, KIP-73 replication quotas: https://cwiki.apache.org/confluence/display/KAFKA/KIP-73+Replication+Quotas
