# Ramp to the knee (RAMP-1)

Status: tooling added 2026-11-21 on `main` (`7609902`), validated locally;
not yet run on AWS. Asked by Rémi: scale tests as dynamic as possible, the
offered rate growing linearly and doubling every X seconds, prepared to run
cleanly on AWS.

## Why a ramp, and not only steps

`MODE=push` climbs ×1.5 per 40 s step and rebuilds nothing between steps;
`MODE=passes` holds fixed rates. Both find a ceiling one level at a time.
What other systems publish suggests two more questions, which a single
continuous ramp answers in minutes:

| Practice elsewhere | What it measures | Here |
| --- | --- | --- |
| Breakpoint test: k6 `ramping-arrival-rate`, YCSB `-target` raised until the achieved rate falls behind the target | the knee of the throughput curve under open-loop arrivals | `-scenario ramp -stop-below 0.9`: the load ends itself at the knee |
| DynamoDB on demand: absorbs up to 2× its previous peak at once; faster growth should be spread over 30 min | how fast capacity follows demand | `RAMP_SHARE=0` (instant 2×) and `RAMP_ELASTIC=1 RAMP_DOUBLES="300 120 60 30"`: the shortest doubling period still green |
| Netflix Cassandra 2011 (48 → 288 nodes, ~1.1 M writes/s), ScyllaDB/Google 1 M writes/s | linear scaling: the same per-node rate at every size, clients scaled with the cluster | one ramp per size, `best_green_per_vnode` compared across sizes (Q1) |
| wrk2, YCSB intended latency, OpenSearch Benchmark throughput-throttled mode | latency from the scheduled arrival, not from when the client got round to it (coordinated omission) | `intended_latency_us_log2` in every load line |
| OpenMessaging Benchmark "max-rate" and backlog workloads | sustainable rate with a bounded backlog, not the peak burst | `best_green`: 10 s held at ≥ 99% acknowledged, nothing shed, intended p99 ≤ 1 s |

## The load

`rate(t) = RAMP_START × N × 2^k × (1 + RAMP_SHARE × f)`, with
`k = ⌊(t − hold) / X⌋` and `f` the fraction of the current period elapsed.
At each period end the level reaches 2^(k+1): share 1 is linear all the way,
share 0 is a pure step, 0.5 grows +50% linearly and jumps the remaining +33%.
Arrivals are open-loop (a 10 ms ticker); a full worker queue sheds arrivals,
counted, never waited for. Keys: uniform over 256 collections, as the other
scaling steps.

Stop rule (in the load process): after the first window, fewer than
`RAMP_STOP` of the writes offered over the last 20 s acknowledged. The
sentinel keeps its own rules; a sentinel stop makes the step red, a knee
does not.

## Verdict per step (`ramp.py`)

- `best_green`, `best_green_per_vnode`: sustainable throughput.
- `knee.offered_rate`: where it stopped; the gap between knee and best green
  is the region where latency, not throughput, gives way.
- `doublings[k]`: ratio and `absorb_s` (seconds from the period start to the
  first 5 s at 95% acknowledged) per doubling.
- `loader_cores_max` against `loader_machine_cores`: near it, the client was
  the limit.
- `durable`: audit read-back, no zone with two writers, no lost key.

Pass criteria are the ladder's: Q1 linear (per-vnode best green at 64 ≥ 80%
of its value at 8), Q2 flat latency (p99 at best green), safe, balanced.

## Local validation, 2026-11-21

One 2-core Linux container, `main` `7609902` plus this change, TLS, HTTP/2
over TCP. One host shares its cores between nodes and load: these numbers
find defects, not throughput.

| Run | Start | Doubling | Knee (offered) | Best green | Audit |
| --- | --- | --- | --- | --- | --- |
| 4 vnodes, `load` alone, share 0.5 | 400/s | 30 s | 3 787/s at 121 s | 2 010/s, p99 ≤ 131 ms | pass, 150 658 keys read back, 0 missing |
| `MODE=ramp SIZES="2 4"` (campaign script, local agent) | 300/s per vnode | 20 s | 4 080/s (n=2), 3 720/s (n=4) | 2 875/s (n=2), 2 140/s (n=4) | pass both |
| `MODE=ramp` with 2 load agents, `RAMP_MAX=3000` | 300/s per vnode | 20 s | none (capped at 3 000/s) | 1 738/s | pass |

At the knee the intended p99 (4.2 s) exceeds the service p99 (2.1 s): the
difference is queueing in the client that the old histogram did not show.
The knee is the same at 2 and 4 vnodes, as expected on one 2-core host.

## AWS plan

Incremental, cheapest first; each stage climbs only on three green passes of
the one before (ladder rule). Prices eu-west-3 on demand
([cost.md](cost.md)): i4i.xlarge 0.398 $/h, c6i.4xlarge about 0.86 $/h.

| Stage | Command (from the repository root) | Machines | Time | Cost |
| --- | --- | --- | --- | --- |
| A. noise and per-vnode knee | `MODE=ramp SIZES="8 16" HOSTS=16 SLOTS=1 HOST_TYPE=i4i.xlarge HOST_PRICE=0.398 RAMP_PASSES=3 TTL=120 ops/experiment/aws/run.sh` | 16 + 2 loaders | ~1 h | ~9 $ |
| B. linearity | `MODE=ramp SIZES="32 64" HOSTS=64 SLOTS=1 HOST_TYPE=i4i.xlarge HOST_PRICE=0.398 TTL=90 ops/experiment/aws/run.sh` | 64 + 8 loaders | ~45 min | ~25 $ |
| C. how fast it follows (elastic) | `MODE=ramp RAMP_ELASTIC=1 RAMP_DOUBLES="300 120 60" HOSTS=2 SLOTS=4 BUDGET=10 TTL=90 ops/experiment/aws/run.sh` | 2 → as needed | ~1 h | ≤ 10 $ |
| D. instant 2× | stage C with `RAMP_SHARE=0` | same | ~1 h | ≤ 10 $ |
| E. 128 vnodes | stage B with `SIZES=128 HOSTS=64 SLOTS=2` or `HOSTS=128` (quota) | | | after B |

Pre-flight, every stage:

- `aws sts get-caller-identity` and the on-demand vCPU quota of eu-west-3
  (stage B: 64 × 4 + 8 × 16 = 384 vCPUs; ask for 512 first).
- `ops/experiment/aws/run.sh destroy` finds nothing left from an earlier run.
- Binaries from the committed tree under test; the run records it.
- Watch `results/live.html`; Ctrl-C tears everything down, and every
  instance ends itself at `TTL` anyway.

Read after each stage: `results/<run>/ramp.jsonl`, then
`python3 ops/experiment/live.py compare` across runs. Record the numbers in
[scaling.md](scaling.md) (fixed sizes) and [elasticity.md](elasticity.md)
(stages C, D).

## Not covered

- Reads under the ramp (`-readers` works with `-scenario ramp` but is not in
  the plan yet): step 3 of the ladder.
- Faults under the ramp: step 7.
- The ramp starts on a fresh, empty cluster: a knee on a cluster already
  holding data is a separate step (fill first, as `stall()` does).
