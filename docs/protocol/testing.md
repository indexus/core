# Testing

Names and status live in [invariants.md](invariants.md) and [verification.md](verification.md).

`go test ./...` runs the short chain. `INDEXUS_LONG=1` explores more space. It adds no rule. `INDEXUS_SOAK=1` runs the modelcheck soak. A rule that exists only under `INDEXUS_LONG=1` is not yet a default rule.

Read `internal/protocol/protocol_contract_test.go` first. Each subtest carries an id (`OWN-1`, `PLAN-1`, `HOT-1`, …) and the matching `TestOWN1_…` function runs on its own.

## Where

| Level | Place | Question |
| --- | --- | --- |
| Spec | `docs/protocol/invariants.md` | What must be true |
| Kernel | `internal/protocol` | Which implementation |
| Contract | `protocol_contract_test.go` | The short reading |
| State space | `internal/modelcheck` | Does any legal sequence break a rule |
| Node | `indexus` | Does the product call the kernel |
| Cost | `internal/simulation` | What a still-correct mesh costs |

`internal/testoracle` is the slow argmin. It does not import the protocol. `internal/testkit` holds no invariant.

A simulation never turns a hypothesis into a guarantee.

## Safety and the rest

Safety (`OWN-1`, `CAP-1`, `HOT-1`, `MOVE-1`, `HND-4`): zero mismatches. One counter-example is a bug.

`HND-2`, `AUTH-1/2/3` and `ROUTE-1` have bounded disk and scheduler evidence under the [failure model](failure-model.md). Views can diverge. These tests do not cover every unbounded crash schedule.

Operational (`MIR-1`, `AUTO-2`): decisions and refusal conditions, not theorems.

Performance (time-to-relief, bytes copied, machine count): simulation only.

## Seeds

A random test that fails must log `seed=` and `step=` (`testkit.DumpSeedOnFailure`). `INDEXUS_SEED` replays the same source.

## Causal runtime coverage

`internal/causal` checks merge laws, dependency holes, exact geometric regions and
single-successor validation. `internal/cluster/causal_*test.go` reopens disks at
transfer cut points. `internal/mesh` exercises concurrent joins, divergent views,
partitions, lost install responses, physical MOVE and warm-mirror divergence.
`internal/modelcheck/causal_test.go` explores 398 bounded states, including 240
with differing routing owners. The simulation fixture uses the causal runtime. The former quorum fixture has
been removed after comparison; its previous failing logs remain available.

Keep failed logs. A corrected targeted rerun is not an uninterrupted green LONG
run. The current validation record is [runtime-audit.md](runtime-audit.md).

## Incremental load campaigns

The [benchmark harness](../benchmarks/README.md) adds reproducible optimistic,
normal, empirical-density and adversarial datasets, stepped open-loop arrival
rates, durable-core runs, lower-rate replays and per-run reports. Saturation and
inconclusive recovery are separate from safety failures. It does not replace the
fault scenarios above or measure HTTP/multi-machine throughput.
