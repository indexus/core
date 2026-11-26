# Placement of a new vnode and machine resources

**Status: integrated on main, revised 2026-11-26. The resource reserve and
shared dashboard below are locally tested; not yet qualified on AWS. The four
sections marked "fix-host" (one decision per machine, backlog in the reserve,
copy budget per host, safe jobs before the end of the join) answer the AWS run
of 2026-11-26 and are tested locally only: nothing in them ran on AWS or on a
real multi-machine cluster.** Code: `internal/autoscale/placement.go` (`Place`),
`internal/autoscale/reserve.go` (`ReadyReserve`),
`internal/adapter/provisioner/placement.go` and `pressure.go`,
`internal/mesh/copy_budget.go`, `indexus/worker.go`, `cmd/experiment/agent.go`
(`GET /facts`), `ops/experiment/elastic/facts.sh` and `spawn.sh`,
`internal/app/node/main.go` (monitoring and safe jobs before the join).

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

1. `new`: an empty machine that is a target (the warm spares).
2. `existing`: the least loaded other target **that the split relieves**.
3. Otherwise, while a machine can still boot: `new` with no machine. The hook
   boots one and fails the request; the donor asks again (it already does so
   when there is no free slot).
4. At the machine cap only: `local` if the donor's machine is a target, then
   any other target. Dividing the vnode still helps a process-bound donor.
5. Refuse the spawn if no admissible machine exists. A quota or budget limit
   never authorizes bypassing resource admission.

**Why local comes last.** Under uniform writes a machine's write load follows
the items its vnodes own: at the stop of the AWS run of 2026-11-26 every
machine's write share matched its item share within one point. A receiver on
the donor's own machine moves nothing off that machine and adds the transfer
to it. In that run the first splits, at 2k/s and 6-16 % CPU, passed the local
headroom check; two machines then held three and four vnodes and carried half
of the writes of fourteen machines at 4k/s, and nothing moves a vnode off a
machine for CPU afterwards.

**Relief.** Agents report each vnode's advisory owned items (`items` in the
facts). The receiver takes about half of the donor vnode's `v` items, so a
machine owning `t` relieves a donor machine owning `d` only when
`t + v/2 < d - v/2`, that is `t + v < d`. Among targets, fewer owned items come
before lower CPU: CPU is a 10 s window, items say where the writes will go.
Without a count for every vnode, or with an unknown donor, the rule is off and
the CPU order applies. Owned items are a proxy for uniform load; a hot spot
with few items is not seen by it (CPU admission still applies).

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

### Independent pressure clocks

The donor tracks four fixed-size clocks: memory rise, CPU rise, projected
memory level and CPU level. Each clock starts when its own predicate becomes
true and resets when that predicate becomes false. Cooling one resource does
not cancel another resource's evidence. A fresh rise cannot hide a qualified
high level. Among qualified signals, memory rise, CPU rise, memory level and
CPU level keep that priority order.

Default limits and durations are unchanged (CPU 60 %, rise hold 12 s, level
hold 30 s). Continuous CPU above its limit therefore qualifies on the first
tick at or after its hold, despite intermittent rises or memory fluctuations.
This is a bound on signal qualification, **not on completed scale-up**: pending
capacity, cooldown, an outgoing transfer or the absence of a valid relief plan
may still delay a spawn. Successful launches and landed capacity reset the
clocks as before. Evaluation is constant work under the controller's existing
mutex, without storage or network I/O.

A process start is also not installed authority. A direct `/v1/scale` request
does not set the donor's `Wanted()` state. The spawned join can correctly be
refused with `ErrNotNeeded` if the donor no longer wants help and the operation
has not begun or activated. Once begun, the existing handoff/recovery rules
remain in force; neither a timeout nor an orchestrator response restores a
consumed write right. See the [timer and provisioner qualification](../benchmarks/pressure-placement-2026-11-26.md).

### Ready capacity: a percentage floor plus the backlog (fix-host)

`-readyReservePct` (AWS `READY_RESERVE_PCT`, initial default 15) asks to keep
receiver offers equivalent to that percentage of the fleet's observed CPU.
That alone ignored the requests already waiting: at about four cores used the
floor is one offer, and the hook forced a boot only when none was in flight.
In the run of 2026-11-26 `booting=1 deficit=0` repeated while several donors
were refused (85 of 101 decisions were `new` without a destination).

`autoscale.ReadyReserve` now counts, in machines (one machine is **one**
offer, whatever its free slots):

```
floor   = ceil(sum(machine_cores * cpu_pct / 100) * reserve_pct / 100 / receiverCores)
pending = distinct requesters whose last request found no machine
ready   = admissible machines, the one promised to this spawn excluded
warming = empty machines that registered lately, held back only by their CPU
boots   = max(0, floor + pending - ready - warming)      (Reserve.Boots)
hook:     launch = min(room, max(0, boots - accepted boot stamps))
```

| Term | Rule | Why |
| --- | --- | --- |
| `floor` | unchanged percentage | keeps a spare ahead of the next request |
| `pending` | one per requester, remembered `waitingMemory` (15 s) after its last request, dropped when it is placed or refused | a vnode has one scale-up in flight (SCALE-1) and asks again about every second after "no machine": asking again is the same need, a second target of the same vnode is not a second machine |
| `ready` | `ReceiverOffer`, the admission predicate | an offer that admission would refuse is not supply |
| `warming` | empty, not receiving, not short of disk or memory, first reported less than `warmingPatience` (60 s) ago | a machine that just registered shows the CPU of its own start (22-25 % measured, above the 16.25 % limit on 4 vCPU). Its boot stamp is gone, so without this term every waiting request would boot another machine |
| accepted boots | counted by the hook, which owns the stamps | supply to come, never ready supply |

A machine is counted in one term at most. The target of the current spawn, a
machine chosen in the last 15 s (`placementMemory`) and a machine with a vnode
still joining are destinations: neither ready nor warming. The floor and the
backlog add up (the reserve is what stays ready once the known requests are
served); the hook then applies the budget, quota and operator ceiling.

With the reserve known the hook no longer forces a boot of its own: this
request is already in `pending`. Without all the facts (an old agent, no
memory or disk reading) the calculation is unknown, the slot rule of the hook
applies as before, and that fallback must be reported, not read as proof of
headroom. The reserve is refreshed on spawn requests, not by an idle daemon.
Fifteen percent, 15 s and 60 s are starting hypotheses, not measured optima.
The terms of each decision are in `GET /v1/placement` (`reserve`) and in
`machines.log` (`reserve=floor=…,pending=…,ready=…,warming=…`).

Not done: a forecast of the load growth during the boot delay.

### One scale decision per machine (fix-host)

A vnode whose firing signal is the CPU or memory of its *machine* sends
`"reason": "host_pressure"` to `/v1/scale`. All the vnodes of that machine see
the same pressure. Answering each would start one receiver, and one more
copy, per vnode. The provisioner coalesces them by donor machine
(`pressure.go`):

1. The requester's machine is read from the facts (`/facts` lists the vnodes
   of each machine). Unknown machine, no facts hook, or another reason: the
   request is handled by vnode, as before.
2. The first admitted request owns the *relief* of its machine.
3. While the relief is in flight, the other host-pressure requests of the
   machine get `200 {"status":"already_starting","coalesced":"host_pressure"}`,
   the answer a target asked twice already gets: no failure for the vnode,
   which then waits its own `scaleUpPatience`.

"In flight" is one of:

| State | Lasts | Constant |
| --- | --- | --- |
| asked | while the owner's request runs | none |
| waiting for a machine | 15 s after the last answer to the owner; the owner's own retries pass (it is the request being retried), any other vnode may take over afterwards | `reliefWait` = `placementMemory` |
| receiver placed, not yet reported | 15 s | `placementMemory` |
| receiver joining | as long as the facts show its machine receiving, at most 3 min | `targetPatience` |

The request may carry `"transfers_in_flight"`. It is logged with the decision
and decides nothing: whether copies already run is bounded by the copy
budget below, not by refusing a relief. Coalesced requests are counted in
`GET /v1/placement` (`decided.host_coalesced`).

### A copy budget per host (fix-host)

The receiver budget of placement (1.75 cores) bounds neither the source nor a
copy between two vnodes of one host: at t=428 s one host ran three outgoing
operations from two vnodes at 96 % CPU. `mesh.CopyBudget` is a counting
semaphore shared by the vnode *processes* of a host: a directory with one
file per slot, each held with `flock`. Node setting
`limits.copy_budget_directory` (off when absent) and `limits.copy_slots`; the
experiment agent gives every slot of a machine `<dir>/copy-budget`
(`-copy-slots`, negative for none).

| Rule | How |
| --- | --- |
| at most N copies per host | an outgoing grain takes one slot before its admission and keeps it until the grain ends |
| a dead process frees its slot | the kernel closes its files; the name left on the slot is taken over |
| source and receiver cannot wait for each other | a transfer holds at most one slot and nobody holds one while waiting for another; the receiver never waits |
| one transfer, one slot | the slot carries the transfer's id: a co-resident receiver finds it and takes none (`copy_slot_shared`) |
| progress | a source waits at most `copySlotWait`, then copies without a slot (`copy_slot_timeouts`) |
| no freeze is lengthened | only a grain with nothing fenced yet (phase before `TransferMoving`) waits; a resumed grain and a receiver's preload take a free slot or proceed at once (`copy_slot_busy`) |
| writes | never look at the budget |

| Constant | Value | Why | Status |
| --- | --- | --- | --- |
| slots | `max(1, cores/2)` | a copy costs about a core at each end; half the cores leaves the other half to foreground | assumed |
| `copySlotWait` | 10 s | longer than a grain usually lasts, shorter than `handoffWait` (20 s) | assumed |
| poll | 20 ms | `flock` has no queue; a waiter retries | assumed |

Limits: reception is throttled only indirectly (a preload occupies a slot,
which a source then waits for; the bound on receivers stays
`maxReceiversPerMachine`). Collection of an installed transfer takes no slot.
`flock` gives no fairness. The budget counts copies, not bytes or CPU.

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

### Safe jobs before the end of the join (fix-host)

The background jobs used to start after the first join attempt, up to 120 s
after the vnode began to acknowledge writes: no autoscale tick, and item
counters at zero (receivers showed 0 items with 6-19 MiB owned). The worker
(`indexus/worker.go`) now has two groups. The safe group starts as soon as
the store holds a first delegatable right (`Store.HasDelegatableRight`,
polled every 200 ms during the join): the first grain of a join, or what a
restarted vnode already held.

| Job | What it does | Changes rights? | Starts |
| --- | --- | --- | --- |
| observe | pings contacts, registers and discovers peers, recounts items and zones (`MeasureItems`, read only) | no; its refresh on a new peer is held, see below | first right |
| update | summary reconcile: refresh the view, fold, flush pending edges | no; the cold fold it can schedule is held | first right |
| autoscale tick | samples demand and resources, may reserve the name of a vnode to spawn (`ReserveSpawns`) and ask the provisioner for it | no right moves: the transfer it leads to is begun by the joiner and validated by the store (`BeginCausal`). This is the path by which a first installed grain can already help another vnode | first right |
| rebalance | gossip sync, `Resume` of interrupted transfers, `Rebalance` (a join), replication when enabled | yes | after the first join attempt returned |
| refresh on a new peer (inside observe) | one rebalance round | yes | held until the join returned |
| cold fold (scheduled by update) | folds the vnode into a survivor | yes | held until the join returned |
| metrics, monitoring | served from `Open` | no | before the join |

From `StartSafe` to `Start` the node holds maintenance
(`Node.HoldMaintenance`). A join that fails (a move whose source is gone, an
unreadable store) stops the safe jobs and waits for them before the process
closes the store. A join that ran out of time is not a failure: the vnode and
its safe jobs keep running, then the rest starts as before.

Why wait for a first right rather than start at `Open`: a vnode without any
right has nothing to count or to delegate, and a spawned vnode that is no
longer needed leaves without having run a job.

## Open points

1. **No rate cap on the transfer.** Every system above throttles the stream;
   Indexus bounds only how many joins a machine receives. A byte-rate cap alone would not bound foreground CPU or make
   `receiverCores` a guarantee. CPU and disk budgets must cover both endpoints.
2. **The constants rest on one run.** `receiverCores` should be measured per
   machine size, and separately for the transfer and for the foreground share.
3. **The donor's cost is bounded in count, not in CPU.** The copy budget
   limits the outgoing grains of a host; it reserves no cores and does not
   pace a copy. Placement still ignores the donor's cost.
4. **Waiting requests still poll.** A donor without a machine asks again
   about every second and each request reads every agent's facts; the answer
   is still a 500 "waiting for a new machine".
5. **Demand signal.** `AutoscaleTick` passes `Queue: 0` and `Service.Demand`
   counts writes applied or refused at the cap. A saturated vnode applies
   fewer writes, so its measured demand falls when the real demand rises.
   Not changed here.
6. **A new machine that never comes.** While a boot is possible the request
   waits. If EC2 refuses every launch while the cap leaves room, the launch
   is retried (the stamps expire after 180 s) and the request is never
   placed: nothing falls back to a busy machine in that case.
7. **Local runs.** All simulated machines share one host: each agent reports
   its own vnodes' CPU against all the host's cores, and the same disk.
8. **Direct EC2 mode** (`-launchTemplate` without `-localDir`) starts one
   instance per vnode and is not concerned.
9. **ScyllaDB's per-shard migration limit** was not found in the pages read;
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
