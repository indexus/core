# Indexus protocol (living spec)

**Source of truth:** protocol pack of 21 September 2026.

This folder is the specification the Core implementation must follow. The previous
mesh spec (R1–R10, named Claim marks, zone-by-zone `/transfer` as ownership) is
archived at [`../protocol-legacy-e119861/`](../protocol-legacy-e119861/README.md).
Do not re-implement R10, parked writes as ownership, or `cannot-take-more` /
second-nearest owners.

## Code lag

Branch `protocol/gated-rebuild` starts at `pre-mirror-handoff-baseline` (`e119861`).
The Go mesh still contains `Transfer` as a byte-copy of residual zones and
`delegationSize` splits. Those are not XOR exceptions. Claim/park/named-mark
ownership is gone. New work implements the gates below; do not start Gate 6
until 0–5 stay green.

| Gate | Spec | Core status |
|---|---|---|
| 0 Geometry | [12](12-validation-gates.md), [02](02-id-xor-model.md) | `encoding.ZoneKeyID` / `StaticOwner` / `VSet`; property battery + 1e6 oracle |
| 1 Read hierarchy | [02](02-id-xor-model.md) §4–6 | child markers, generation pin, Get follows XOR not sticky Own |
| 2 Machine accounting | [04](04-protocol-spec.md) C1–C4 | `domain.Machine` mutex + concurrent admission; client insert admits before ACK |
| 3 MOVE host | [09](09-move-placement.md) | `MoveHost` keeps vnode id; ResourceOffers; residual donor freeze |
| 4 Handoff | [07](07-handoff-read-consistency.md) | snapshot→READY, ρ abort, crash-at-phase, MATERIALIZE gate |
| 5 Fenced activation | [07](07-handoff-read-consistency.md) §5–6 | `Activation.CanCommit`; batch copy D→final; FORWARD_ONLY ∉ V_active |
| 6+ Hot spawn, W1, balloons | [05](05-w1-stable-skeleton.md)–[08](08-p2p-control-plane-balloons.md) | not yet |

The one law that is never an exception:

> `owner(z) = argmin_{v in V_active} id(z) XOR id(v)`

Capacity, heat, and placement never rewrite that function. They add, move, or
retire vnodes, or they refuse an insert until a scale/move can reserve capacity.

## Documents

0. [00 — Présentation](00-presentation.md) — lecture narrative (ownership XOR, mesh adaptatif, handoff, index client)
1. [01 — Executive summary](01-executive-summary.md)
2. [02 — IDs and XOR](02-id-xor-model.md)
3. [03 — Design decisions](03-design-decisions.md)
4. [04 — Normative spec](04-protocol-spec.md)
5. [05 — W1 skeleton](05-w1-stable-skeleton.md)
6. [06 — Hot path](06-hot-path.md)
7. [07 — Handoff and reads](07-handoff-read-consistency.md)
8. [08 — P2P balloons](08-p2p-control-plane-balloons.md)
9. [09 — MOVE and placement](09-move-placement.md)
10. [10 — Simulator oracles](10-simulator-oracles.md)
11. [11 — Datasets](11-datasets-scenarios.md)
12. [12 — Validation gates](12-validation-gates.md)
13. [13 — Edge cases](13-edge-cases.md)
14. [14 — Results](14-results.md)
15. [15 — Performance bounds](15-performance-bounds.md)
16. [16 — Prior art](16-prior-art.md)
17. [17 — Implementation roadmap](17-implementation-roadmap.md)
18. [18 — Observability](18-observability.md)
19. [19 — Open questions](19-open-questions.md)
20. [20 — Presentation](20-presentation-progress.md)
21. [21 — One page](21-one-page-summary.md)

Simulation figures and CSVs from the pack are not copied here (large binaries).
They remain in the research snapshot that produced this pack.

Code comments that still cite `docs/protocol.md` §R10 refer to the **legacy**
document set, not this folder.
