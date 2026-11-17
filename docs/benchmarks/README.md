# Indexus benchmarks: reference documents

What the protocol has been measured to do, on which machines, from which
commit, with how much noise. Method for every figure: [protocol.md](protocol.md).

## Summary of measured capabilities

| Capability | Measured | Conditions | Source |
| --- | --- | --- | --- |
| Sustained acknowledged writes | 48 000/s, 3 of 3 passes green, CV 0.1% | 16 × i4i.xlarge, one vnode each, 3 000 offered/s per vnode | [freshness.md](freshness.md), run `exp-20261117-134420-before` / `-after` |
| Durability under saturation | 0 acknowledged write lost, 0 zone with two writers, in every step | same | same |
| Per-vnode linear scaling | per-vnode capacity equal at 4, 8 and 16 vnodes (100% efficiency) | 16 × c6i.xlarge, 2026-11-16 | [p2p-findings-2026-11-15.md](p2p-findings-2026-11-15.md), campaign 8 |
| Root-total freshness | p50 ≤ 524 ms, p99 ≤ 2.1 s up to 2 000 writes/s per vnode | 16 × i4i.xlarge | [freshness.md](freshness.md) |
| Write latency at fixed load per vnode | p99 ≤ 16 ms at 1 000/s per vnode, ≤ 33 ms at 2 000/s | 16 × i4i.xlarge | [freshness.md](freshness.md) |
| Cost | about 7 500 acknowledged writes/s per dollar-hour of node machines | 16 × i4i.xlarge at 0.398 $/h, eu-west-3 on demand | this page |

## Documents

| Document | Question | State |
| --- | --- | --- |
| [protocol.md](protocol.md) | How is a figure produced, and how noisy is it? | written |
| [freshness.md](freshness.md) | How late is a collection total? | written: 16 vnodes, before/after REM-112 |
| scaling.md | Does throughput grow linearly with vnodes up to 64? | to measure: 32 and 64 machines in passes |
| cost.md | Which machine and vnodes per machine give the most writes per dollar? | to measure |
| elasticity.md | Does a 10× spike split and calm fold back? | to measure |
| faults.md | Crashes, restarts, partitions, hostile clients | to measure |
| [p2p-experiment.md](p2p-experiment.md) | The questions and pass criteria | plan |
| [p2p-findings-2026-11-15.md](p2p-findings-2026-11-15.md) | Defects found and fixed while scaling | log |
| [storage-stall-2026-11-16.md](storage-stall-2026-11-16.md) | Storage stalls behind merges | log |

## Known limits

- The owner of a collection's root receives every summary of that collection.
  At 3 000 writes/s per vnode on 16 nodes its handling time reaches 100 to
  500 ms, pushes time out and back off, and the root total can lag by up to
  about 16 s. Writes are not affected. See [freshness.md](freshness.md).
- Throughput beyond 16 nodes in this protocol is not measured yet. Earlier
  single-pass runs at 32 machines (72 964/s acknowledged, peak 101 665/s) are
  not archived here and will be replayed.
