# Cleanup

> A cleanup is successful when the code becomes easier to prove correct without changing what is correct.

The topology CRDT migration is a separately measured R2 change; it must not be reported as neutral cleanup. See [the transition audit](protocol/runtime-audit.md) and [the previous eight-pass measurements](refactor-measurements.md). The [CRDT measurements](crdt-transition-measurements.md) separate protocol additions from retired executable code.

This document is the process contract. [protocol/](protocol/) stays the source of truth for behaviour. A cleanup PR may not change protocol properties, observable interfaces, or results. It only reduces mental surface and execution paths.

```text
MentalSurface = Concepts + Branches + StateOwners + CallIndirections + ExceptionalPaths
```

External behaviour and protocol invariants are identical before and after. Less code, fewer functions, fewer call levels, fewer intermediate states, fewer ambiguous names, fewer legacy paths, fewer duplicated logs and errors. No semantic change in the same PR.

## Change classes

| Class | Meaning | In a cleanup PR |
| --- | --- | --- |
| **R0** mechanical | Rename, move a file, inline a trivial wrapper, delete a dead private helper, merge two tiny files | yes |
| **R1** structural | Shorter call chain, merge two functions, drop a useless abstraction, shrink an interface, centralise error handling. Same observable behaviour | yes |
| **R2** correctness | Ownership exceptions, `PREPARED` vs `CUTOVER_READY`, a second planner, any change that needs a new or rewritten invariant | no |
| **R3** performance | New index, cache, batching, faster ownership lookup | no |

```text
Cleanup = R0 + R1
```

R2 and R3 have their own invariants, tests and spec edits. They do not share a PR with cleanup.

Known R2 items already done on this branch (root `insert`, `deleteOp` XOR, `Current()` clone, legacy spawn fallback, parent start on `PREPARED`) stay closed. A cleanup PR does not reopen them.

## Baseline

Before a cleanup series, freeze a reference. The scanner writes it into every file under `.local/audit/`.

```text
commit SHA
Go version
package count
.go file count
production LOC
test LOC
function count
method count
export count
```

These numbers detect a “cleanup” that added code. They are not a target to minimise blindly.

Recorded commands, for later cleanup PRs (not this scan pass):

```bash
go test ./...
go vet ./...
go test -race ./internal/protocol/... ./indexus/...
```

A large series also records `INDEXUS_LONG=1 go test ./...`.

## Audit maps

`.local/audit/` is generated, never committed (`.local/` is gitignored).

| File | Content |
| --- | --- |
| `packages.md` | Role, imports, LOC, exports |
| `symbols.md` | Every function and method, with review flags |
| `calls.md` | Direct AST call edges |
| `state-writes.md` | Writes and calls that touch `V_active` / `.Active`, `ReserveIncoming`, `Freeze`, `CAS`, `insert`, `deleteOp` |
| `errors.md` | Construction, `errors.Is` / `errors.As`, text matching, ignored errors, `panic` |
| `logs.md` | `slog` / `log` by level |
| `tests.md` | `Test*` joined to [protocol/verification.md](protocol/verification.md) IDs |
| `legacy.md` | Residue of archived names in current code. Archive text is a hint, not a spec |
| `cleanup-candidates.md` | Ranked `HIGH` / `MEDIUM` / `LOW` with a verdict and an R class |
| `tests-coverage.md` | One row per test: level, invariant, overlap, verdict |

Regenerate with `python3 ops/audit/scan.py`. The wrapper runs `ops/audit/scan.go` so function boundaries, imports and call expressions come from `go/ast`.

## Function classes

Every function is one of:

| Class | Example | Expected |
| --- | --- | --- |
| `PURE` | `XORCompare`, `GuardBit`, `scoreCandidate` | No I/O, no logger, no mutable global, deterministic |
| `STATE_TRANSITION` | `TopologyReplica.Merge`, `PrepareCausal`, `EmitCausal` | Owns the state it writes; checks invariants; no extra side effect |
| `ORCHESTRATION` | `Service.Write`, `AutoscaleTick`, `Service.Join` | Little logic; calls the owner of each rule; does not recompute XOR, capacity or handoff |
| `ADAPTER` | HTTP handler, S3, issuer spawn | `decode → call → encode`. No business decision |
| `COMPATIBILITY` | Temporary wrapper, alias, old API | Needs a reason and a removal condition, or it becomes permanent |
| `DEAD` | No real caller, no justified public surface, no named test | Delete. Git is the archive |

Each step on a critical path must add a real responsibility. A chain of wrappers is a cleanup candidate.

Target write path:

```text
Write → durable authority check → local Apply / forward to holder
```

Target handoff path:

```text
handoff → capture / mirror → freeze → stage → emit → install → source GC
```

## Review triggers

Triggers open a question (“can this be simpler?”). They are not CI failures.

A function is reviewed when any of:

```text
LOC            > 40
nesting        > 3
parameters     > 5
branches       > 8
direct callees > 8
```

A production file is reviewed when:

```text
production LOC > 400
```

or it mixes more than about eight distinct concepts. Do not split a cohesive file (`topology.go`) into five eighty-line files. High cohesion beats small files.

An interface with more than five methods is reviewed for mixed roles. The interface belongs to the consumer. One implementation, one caller, and no test substitution usually means the interface costs more than it saves.

Everything that can be private must be. An export used only by the package’s tests is probably private.

## Reserved names

| Word | Meaning |
| --- | --- |
| `Owner` | XOR only: `argmin XOR(z, V_active)`. Never tree, machine, or storage |
| `Local` | Bytes physically on this node. Not owner |
| `Active` | Participant in `V_active` |
| `Residual` | Bytes kept after ownership is lost. Never authoritative |
| `Ready` | Ambiguous alone. Use `Prepared`, `CutoverReady`, or `Active` |

Names that deserve an audit when a later PR is accepted: `find`, `add`, `deleteOp`, `ownsLocation`, `delegatedCover`. Possible targets: `resolveOwnerContact`, `applyLocalInsert`, `applyLocalDelete`, `hasLocalTreeCoverage`, `delegatedChildCover`. Do not rename in this scan pass.

`ownsLocation` versus `Owner()` is the dangerous pair: the first is the local tree, the second is XOR.

## Errors

The kernel returns `error` and does not log it. The observable boundary decides the log.

Sentinel or typed errors exist only when a caller branches with `errors.Is` or `errors.As` (`ErrSafeSplitInsufficient`, `ErrNotWired`, `ErrStaleTopology`). Otherwise a wrapped error is enough.

Wrap at a responsibility boundary:

```go
fmt.Errorf("prepare handoff %s: %w", id, err)
```

Do not wrap the same fact four times. Never match text:

```go
strings.Contains(err.Error(), "stale") // forbidden
```

Log a failure once, at the level where it becomes an observable event. A network or data error must never become a `panic`.

## Logging

| Level | Use |
| --- | --- |
| `DEBUG` | RPC start/end, mirror backlog, routing decision, planner candidate |
| `INFO` | Join, leave, handoff started / prepared / activated, certified activation merged, autoscale action, machine spawned or drained |
| `WARN` | Recoverable surprise: stale topology rejected, mirror cannot converge, handoff retried, forward hop near limit |
| `ERROR` | The operation fails at the boundary: node failed to start, HTTP request cannot complete, handoff recovery impossible |

No `ERROR` in a `PURE` function. No item content, full vector, or user payload in default logs. Use ids, counts, bytes, and digests.

Standard field names:

```text
node vnode machine zone component causal_frontier topology_digest authority_token placement_tip
handoff seq barrier source target reason error
```

One spelling per field. Not `nodeID` in one file and `node_id` in another.

## State

A cluster of bools (`copying`, `ready`, `frozen`, `committed`, `aborted`) is a state machine in disguise. Prefer one explicit type and one transition function.

There is one logical owner of each mutable state. The scanner looks for a second truth of ownership, topology, capacity, or handoff (`Owner(`, `owns`, `nearest`, `XOR`, `registered`, `topologyView`, `V_active`, `capacity`, `handoff`, `ready`). `state-writes.md` lists who writes `V_active`, reservations, handoff phase, and zone sequence. Ten writers of the same field is a red signal.

The causal runtime changes its local active set only through validated `TopologyReplica.Merge`. Kernel CAS remains a local-model/legacy facility. Architecture tests already lock that (`TestArchitectureImports`, `TestArchitectureActiveOnlyInTopology`, `TestARCH_AdaptersAreTransport` in `internal/protocol/architecture_test.go`). This process does not add new `ARCH` tests.

## Tests

One readable test per rule, plus one wider exploration only if it catches a different failure.

```text
1 rule → 1 readable test + 1 extra exploration if it adds a failure class
```

Not eight slightly different tests of the same property. A correctness property should have a short deterministic test that documents the rule, optionally a property or fuzz test that widens the input space, and a LONG or model-check run only when more states are needed.

`INDEXUS_LONG=1` adds cases, not rules. A test stays only if it answers: *which distinct regression does it catch that the others would miss?*

Do not delete or rewrite the tests in the same commit as the code they protect.

```text
1. current tests green
2. refactor the code
3. tests still green
4. optional test cleanup in a later PR
```

### Tests per cleanup class

**R0:** `go test` and `go vet` on the affected package, then `go test ./...`.

**R1:** the R0 commands, plus `go test -race` on the affected package and `go test ./internal/protocol -run TestProtocolContract`, plus every named invariant the change touches.

**Handoff, topology, or capacity** (even if cleanup-only):

```bash
go test -race ./internal/protocol/... ./indexus/...
INDEXUS_LONG=1 go test ./internal/protocol/... ./internal/modelcheck/...
```

## Neutrality block

Every cleanup PR states:

```text
Cleanup scope:
    <paths>

Behaviour changes:
    NONE

Protocol invariants touched:
    <ids or none>

Public API changes:
    NONE

Wire format changes:
    NONE

Error identity changes:
    NONE

Logging semantics:
    NONE / listed

Before:
    N functions, N LOC, max nesting N, call depth N

After:
    N functions, N LOC, max nesting N, call depth N
```

## Definition of done

A module is cleaned when:

- its role is one sentence and `doc.go` matches the code
- no forbidden import
- each mutable state has one owner
- no function reproduces a rule that belongs to another module
- exported API is minimal
- no ambiguous helper, no wrapper without value, no known dead code
- errors and logs follow this document
- named tests are green; the relevant race run is green
- no undeclared functional change

## Scan order and refactor order

Scan, so the kernel vocabulary can judge the rest:

```text
1. internal/protocol
2. indexus
3. adapters
4. modelcheck / testoracle / testkit
5. cmd
6. archive (residue detector only)
```

Refactor in the opposite direction for the kernel. Later cleanup PRs start at adapters and Node orchestration. Do not “improve” protocol math. Touch the kernel only for a real duplication, a one-line wrapper, an ambiguous state name, an oversized interface, or an error/log inconsistency.

`indexus` is where cleanup usually pays. Look for legacy routing, local-ownership shortcuts, duplicated orchestration, old rebalance paths, queue/cache wrappers, storage plumbing, mixed responsibilities. Known ownership bugs are R2 and already closed.

Adapters stay boring: decode, call the node, encode. `Owner`, `XOR`, capacity, HotTrie, or a handoff decision inside an adapter is a defect.

Archive text never defines the current protocol. The scanner compares archived names to current hits so residue stays visible. It must not copy an old architecture because the archive still mentions it.

## Candidates

```text
RefactorValue = (Duplication + BranchReduction + CallDepthReduction + StateOwnershipClarity) / ChangeRisk
```

Enough to rank `HIGH` / `MEDIUM` / `LOW`.

| Rank | Typical |
| --- | --- |
| HIGH | Trivial wrapper chains, dead compatibility, duplicate owner helpers, duplicate error wrapping, ambiguous local-vs-owner helpers, one-function packages |
| MEDIUM | Large orchestration, broad interfaces, duplicated state transitions |
| LOW | Short tested pure functions, protocol math, modelcheck and oracle code |

Verdicts: `KEEP`, `INLINE`, `MERGE`, `SPLIT`, `RENAME`, `MOVE`, `DELETE`. Kernel math that is already short is `KEEP` / `LOW`. Do not refactor what is already simple.

Accept the candidate list before any rename or merge.

## Local experience cleanup — 2026-11-06

This pass covers core, weather/3D, SDK and dashboard. It removes unreachable
code and old tooling without changing the active protocol, application modes,
collections or source data. Baseline and per-file deletion hashes are recorded
in `.local/cleanup-20261106/`.

| Area | Change | Evidence |
| --- | --- | --- |
| Core | Three unused private helpers removed; empty retired command directories removed | No call sites; full Go tests and vet pass |
| Weather/3D | 32 obsolete experiment/code/test files removed | Runtime dependency graph and preparation/script references checked |
| Offline meshes | Exporter, codec, native comparison runners, meshoptimizer and SciPy dependency removed | Current reconstruction consumes point moments at runtime; obsolete codec tests removed only |
| Test oracles | Four reference helpers moved out of application source to `test/support/` | Weighted means, negative values, time boundaries and immutable packing remain tested |
| Preparation | LiDAR collection adapter moved into `scripts/lib/`; only compressed LiDAR outputs retained | Current verifier reads compressed files directly |
| SDK | Stale secondary package-manager files removed; logs moved under ignored `.local/` | npm remains the existing tracked lockfile/workflow |
| Repository hygiene | Generated build copies, Python caches, debug logs and stale ignore entries removed | Databases, original observations, backups and scientific notes retained |

The weather README now describes the current SDK loading path and the three
3D modes. Research notes are explicitly historical; project origins/commit
metadata remain in `weather/docs/research-projects.json`. Useful preparation
and review tools remain executable. No application module under weather `src/`
is left outside the runtime dependency graph.

Measured source reduction: about 1,600 lines, excluding documentation and
without counting generated dependencies. Twelve old tests disappeared because
they exercised the removed synthetic demo, painted-ground prototype and offline
mesh codec. The 100 remaining weather/3D tests and all 204 SDK tests pass.

Validation: `go test ./...`, `go vet ./...`, SDK tests/build, weather/3D tests and
builds, dashboard build, Python syntax, live SDK reads and whitespace checks.
LiDAR verification conserves 2,098,806 Lyon observations through all ten levels;
world verification preserves all 10,834,421 source observations across five
scenes, including source-block hashes and spatial collection totals.

## Nettoyage Go complémentaire

Le [rapport du 6 novembre](go-core-cleanup.md) décrit les suppressions du stockage
non causal, des stubs, des APIs retirées et des moteurs historiques de tests,
ainsi que le remplacement des oracles par des contrôles des données courantes.

La [deuxième passe mesurée](cleanup-before-after-2026-11-06.md) compare les
allocations des agrégats, codecs et snapshots avant/après, avec les limites des mesures.
