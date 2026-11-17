# Elasticity: spike, split, calm, fold

Does the network absorb a 10× spike on one prefix by splitting vnodes under
load, then fold back when the spike is over, without a frozen zone or a lost
write? How long until it is back in equilibrium?

## Scenario

| Phase | Load | Expected |
| --- | --- | --- |
| Base | uniform writes, 4 vnodes, 300 writes/s | steady, one knowledge version |
| Spike | 10× the base rate on one prefix (`-scenario spike -spike-factor 10`) for 2 min | vnodes that own the hot prefix exceed their scaling trigger and split; new vnodes join through the provisioner one at a time; acked rate recovers |
| Calm | no writes for 7 min | cold vnodes fold back (COLD-2); retired vnodes leave and free their slot |

The scaling trigger is item-driven (`scaling.items_per_vnode`, 20 000 by
default in experiments) so that splits are deterministic and the vnode, not
the host, is the bottleneck. Tools: `ops/experiment/elastic_local.sh` (local),
the `dynamics` phase of `ops/experiment/aws/scenarios.sh` with a provisioner
(AWS).

## Measurements

From the observer (`metrics.jsonl`, one sample per node every 2 s) and the
event journal (one line per handoff, split, fold, join, retirement):

- vnode count over time, and the time from the spike start to the first split
  and to the last join;
- acked over offered during the spike, and the deepest dip;
- handoff duration and MB/s;
- **time to equilibrium**: from the end of the spike until the vnode count is
  stable for 60 s, no handoff is open, and one knowledge version is shared;
- after the calm: zones fenced with no transfer in progress (must be 0, REM-88),
  retired vnodes still holding slots, knowledge bytes per vnode;
- the audit with every acknowledged key read back (`-sample 0`).

## Green

The common criteria of [faults.md](faults.md), plus: every split finishes or
aborts within 2 minutes, the vnode count after the calm is back within one of
its count before the spike, and no zone is left fenced.

## Results

None yet in this protocol. Earlier single runs: COLD-2 folded 8 vnodes into one
after a hot run with every row on the survivor
([p2p-findings-2026-11-15.md](p2p-findings-2026-11-15.md), "Held"); open
problems then were stuck transfers fencing their zones and knowledge growing
with zones moved (items 1, 2 and 4 of "Open" there).

A first local run on 2026-11-17 (2 agents × 8 slots, spike to 3 000 writes/s)
was lost when the host crashed; it will be replayed with fewer slots.
