# Horizontal scaling

Does acknowledged write throughput grow linearly with vnodes, at the same
load per vnode, with latency that does not grow with the network?

Method: [protocol.md](protocol.md), `MODE=passes`, 3 passes per size, each on a
cluster rebuilt from genesis, 40 s steps, uniform writes over 256 collections.
Machines: i4i.xlarge (4 vCPU, local NVMe), one vnode each, eu-west-3, TLS and
HTTP/3 between nodes; load from c6i.4xlarge machines (2 at 16 vnodes, 4 at 32),
never above 2.7 of their 16 cores.

## Result: 16 → 32 vnodes

| Writes/s per vnode | 16 vnodes: acked/s (CV) | 32 vnodes: acked/s (CV) | Efficiency per vnode, 32 vs 16 | Write p99, 16 / 32 | Busiest node, cores of 4 |
| --- | --- | --- | --- | --- | --- |
| 1 000 | 16 000 (0.0%) | 31 998 (0.0%) | 100% | ≤ 16 / ≤ 16 ms | 1.1 / 1.3 |
| 2 000 | 31 999 (0.0%) | 63 999 (0.0%) | 100% | ≤ 33 / ≤ 33 ms | 2.1 / 2.3 |
| 3 000 | 47 991 (0.0%) | 95 987 (0.0%) | 100% | ≤ 524 / ≤ 524 ms | 3.0 / 3.1 |

Every step of the 18 was green: at least 99.95% of offered writes acknowledged
in the steady part, no acknowledged write missing in the audit read-back, no zone
with two writers, every collection total exact, 0 UDP datagram dropped.

- **Linear.** Doubling the vnodes doubles acknowledged throughput at every load
  level tested, to the write (96 000/s at 32 vnodes, 48 000/s at 16). The pass
  criterion of [p2p-experiment.md](p2p-experiment.md) Q1 is efficiency ≥ 80%.
- **Flat latency.** At a fixed load per vnode the write p99 is in the same log2
  bucket at 16 and 32 vnodes (Q2: p99(N) ≤ 1.5 × p99(16)). The tail grows with
  load per vnode, not with network size: at 3 000/s per vnode the nodes are at
  three quarters of their CPU.
- **Balanced.** The busiest node handles 3.2% of the mesh requests at 32 vnodes
  (mean 3.1%) and 6.4% at 16 (mean 6.25%): max/mean ≤ 1.03 (Q9: ≤ 2).
- **Not yet the ceiling.** 3 000 writes/s per vnode is the highest rate tested
  in passes, and every pass was green. A single-pass ramp (`MODE=push`) on 16
  i4i.xlarge in an earlier session reached 52 440/s; not archived here.

Runs: `ops/experiment/results/exp-20261117-134420-after` (16 vnodes, commit
`54ba6e5`) and `exp-20261117-161419-scale32` (32 vnodes, commit `6a7c8fe`).
Between these commits only documentation and experiment scripts changed.

## Earlier measurements

Campaign 8, 2026-11-16, 16 × c6i.xlarge (gp3 disks), one pass per step:
per-vnode capacity equal at 4, 8 and 16 vnodes (1 518 writes/s per vnode green
at every size): see [p2p-findings-2026-11-15.md](p2p-findings-2026-11-15.md).
That tree had the storage stall fixed later ([storage-stall-2026-11-16.md](storage-stall-2026-11-16.md)).

## Next

- 64 vnodes on 64 machines (REM-85), same rates, 3 passes; then the ceiling per
  vnode with a ramp above 3 000/s.
- Gossip cost per node at 16, 32 and 64 (Q3: grows like log N).
