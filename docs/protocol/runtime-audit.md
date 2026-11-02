# Causal runtime transition audit — 22 September 2026

The transition follows the supplied plan: keep XOR pure, add a certified topology
CRDT, separate disk authority, connect transport and restart, qualify fault scenarios, then remove the quorum implementation. Raft and its
network wiring are now removed; useful historical local-model tests remain
fixtures only. The final suite below validates the resulting executable.

## Implemented path

- `internal/causal`: grow-only activations, causal frontier, exact region algebra,
  certificate partitions, join intents and separate placement chains.
- `internal/cluster/causal_data.go`: durable scoped intent/freeze, copy/mirror
  staging, unique emission, atomic install, replay receipts and fenced source GC.
- `internal/mesh`: per-node anti-entropy, stale forwarding, ADD rebase, excess
  authority reconciliation, source and shadow-receiver recovery, explicit MOVE.
- `indexus/mesh_runtime.go`: actual client writes, deletes, reads, cache behavior,
  monitoring and periodic maintenance. Autoscale persists exact causal intents.
- `cmd/node`: default causal startup, authenticated HTTP, disk identity pin,
  bootstrap discovery and explicit MOVE. Existing quorum storage is refused.

Neither cached control state nor incoming gossip can install writable grants.
The control cache matches exact durable bytes, including fences, rather than a
clock or generation. A rolled-back write cannot create a matching stale cache.

## Failures retained and corrected during qualification

The first causal LONG campaign exposed cache behavior drift and a transient
conflict misclassified as a background failure. Targeted repeated reruns pass
after correcting those paths. Loss injection also exposed a shadow receiver that
could wait for a donor maintenance worker that had not started. The receiver now drives its own incomplete install recovery. A competing join
also completes an orphaned overlapping reservation before rebasing; neither
requires a donor background worker. Dedicated regressions cover both cases.
Three repeated campaigns at 20% and 50% transfer loss passed after these fixes. Failed logs are retained under `.local/crdt-transition/`.

Warm mirror tests verify concurrent deletion/insertion, refusal to freeze when
backlog does not shrink, and retry without resetting receiver progress. Actual
disk tests reopen both participants at six durable cuts. The independent bounded
scheduler visits 398 states, including 240 with different routing owners.

A later full LONG run passed all simulation scenarios except path-fill. That test
inferred the root-query owner from leaf-record placement, although those are
different XOR keys. The fixture now uses the independent XOR oracle for the root,
retains all three cache assertions, checks the initial cache miss and requires
exactly one stored row. Twelve repetitions passed. The failed campaign remains
`long-final.jsonl`; it is not relabeled green.

## Final qualification

| Check | Evidence under `.local/crdt-transition/` | Result |
| --- | --- | --- |
| Complete ordinary suite | `short-qualified.log` | PASS |
| Complete race suite | `race-qualified.log` | PASS |
| Static checks | `vet-qualified.log` | PASS |
| Documentation-to-test contract | `doc-contract.log` | PASS |
| Independent root-owner/cache regression, 12 repetitions | `pathfill-oracle.log` | PASS |
| Actual executable dependency graph | `executable-deps.txt` | no Raft package |
| Full LONG on final Go sources | `long-qualified.jsonl` | PASS |

The uninterrupted final LONG campaign passed all packages, including 20 passing
top-level simulation scenarios (242 seconds for that package). The qualified
Go-source manifest is `qualified-source-sha256.json`. Earlier failures remain
separate evidence, not erased history.

The host MOVE test also covers return to a previously retired disk. Resetting its
move marker does not restore consumed grants; only a new certified install can
make it writable again. The later placement successor is selected by its exact
digest during retries.

The local script and deployment bootstrap template pass shell syntax checks; only
the initial bootstrap gains `-createCluster`. No cloud deployment was performed.

## Previous audit and measurements

The [pre-transition refactor](../refactor-measurements.md) removed 182 production
LOC and added nine test LOC across eight measured passes. Its full LONG run then
failed join-during-rebalance, severe transfer loss and path-fill. These failures
are retained in `.local/refactor-measured/long-final.jsonl`; the old runtime is not
a certified baseline. The historical 479-line attribution was withdrawn.

The CRDT transition is R2 protocol work. Its added/removed lines must be reported
separately, not presented as neutral cleanup. See [transition measurements](../crdt-transition-measurements.md): net +543 production LOC and +1,996 test/fixture LOC. No pre-existing user migration was
reset and no commit, pull request or deployment was performed.

## Boundaries

Logical REMOVE, cold regional retirement, replicated user-data failover and proof
compaction remain outside CRDT v1. Physical MOVE is explicit. Mutable authority
has local coordination; topology convergence does not remove that necessity.
The operating assumptions are [failure-model.md](failure-model.md).

## Subsequent specification review

The later [ZIP conformance review](spec-review-2026-09-22.md) reproduced four
defects despite this earlier passing suite, corrected them and records its own
validation. This page is the historical transition qualification, not the final
claim for the updated code.
