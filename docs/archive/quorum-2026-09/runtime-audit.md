# Runtime audit — 2026-09-21

The kernel contract alone is not an end-to-end durability contract. This audit
first identified the legacy runtime gaps below, then implemented the explicitly
requested durable cluster path. **Implementation and workload verification are
still in progress; this is not a deployment sign-off.**

## Scope and baseline

Reviewed the working tree supplied by the user, not only commit
`e11986152cfad43575d32400cdd090a09fc2aa84`. It already contained a large uncommitted
layout migration. Those changes were preserved. Baseline: Go 1.24.1, 17 packages,
195 Go files, 17,572 production LOC, 19,464 test LOC, 991 functions, 703 methods
(scanner definitions). The original `go test ./...` passed.

## Correctness changes

| Boundary | Defect | Change and regression test |
| --- | --- | --- |
| Admission / WAL | A full queue rejected a write after logging it; restart applied the rejected operation | Queue capacity and persistence share one admission critical section, for inserts and deletes. `TestIngressFullQueueLeavesNoWALRecord`, `TestRefusedWriteDoesNotReplayFromWAL` |
| Frozen retry | A failed insert lived both in ingress and in `Gate.parked` | Runtime keeps the original `Element` in ingress, including operation, root and metering. `TestFrozenIngressHasOneRetryOwner` |
| Freeze / apply | Insert could pass its check before freeze; delete never checked freeze | Local insert and delete share `applyGate` with capture and freeze. `TestFrozenDeleteDoesNotMutate`; existing handoff tests |
| Mirror updates | An id present in the snapshot suppressed subsequent changes to that id | Removed the snapshot-id filter; use the applied mutation sequence. `TestMirrorIncludesUpdateOfSnapshotIdentity` |
| Mirror deletes | Delete produced a local tombstone but no mirror record | Mirror the tombstone with its generation. `TestMirrorIncludesDeleteAfterSnapshot` |
| Mirror ACK | Successful transport delivery never advanced the donor pipeline's applied watermark | Account for acknowledged mirror sequences before freeze. `TestMirrorAcknowledgementAdvancesFreeze`. This is not a durable receiver certificate |
| Residual transfer | The residual branch skipped convergence and froze at S, even after overflow | Both branches converge, freeze and flush; overflow aborts without dropping bytes. `TestResidualMoveRefusesOverflow` |
| Forward traces | Concurrent Put/Get/Resolve/Forget accessed an unprotected map | Table owns a mutex. `TestForwardTableConcurrentAccess` under `-race` |
| Checkpoint / admission | An ingress accepted after snapshot capture could be removed by WAL rotation | Checkpoint excludes admission through Save. `TestCheckpointCannotRotateNewlyAcceptedIngress` |
| Checkpoint / worker | A consumed element was invisible to a snapshot until apply or requeue | Production workers take a checkpoint read fence before dequeue; leave drain uses the same fence |
| Model exploration | Cloning a handoff copied a mutex | Clone logical fields into a fresh pipeline; `go vet` detects the old copy |

An old test deliberately expected a refused write to reappear on restart. Its
expectation was corrected as an R2 change. Several forwarding fixtures activated
the owner of `@` but wrote to `aa`; a randomly generated node could own `aa` and
invalidate the fixture. The fixtures now target the actual written key.

Admission holds the queue mutex during WAL persistence. This deliberately closes
the reject-versus-replay window; it also serializes persistence for this queue and
may reduce fsync batching. No throughput improvement is claimed. A reservation
scheme can be evaluated separately with its own concurrency tests.

## Legacy runtime gaps found at baseline

1. **Distributed topology and recovery are not wired.** The node creates a view
   containing itself at startup. There is no production coordinator publishing a
   validated component and persisting/recovering an authoritative generation.
   `activateVNodes` had only test callers and now lives in test helpers.
   `commitActivation` had no callers, set `IntentPersisted = true` without I/O,
   and was deleted as dead code. Removing it does not implement REC-1 or
   SCALE-WIRE-1 in the runtime. A mesh-wide fencing/authority design is required.
2. **Ingress acceptance is not a leader-generation ACK.** `New` durably queues at
   the receiving node when its adapter supports `SyncAppend`; ownership is
   resolved later. The fallback Storage interface only exposes `Append`.
   Frozen zones can still have earlier accepted work waiting in ingress. The
   stronger ACK definition in failure-model.md remains a target, not implemented
   runtime behaviour.
3. **Copy ACK does not certify durable state through F.** `Copy` accepts snapshot,
   seal and barrier items without a persistent per-session contiguous-sequence
   receiver. Staging is in memory; live copy uses ordinary append; topology is
   not persisted. `MayDropResidual` is a correct Boolean rule but the runtime
   inputs are not durable certificates. Existing GC tests demonstrate gating
   under their fixtures, not survival of a receiver crash after a real ACK.
4. **Replay identity is only partially implemented.** `Collection.Add` is already
   idempotent for equal `(location,id,metrics)` and replaces changed metrics.
   Thus the pasted audit's claim of automatic double counting was too broad.
   This does not provide `(session,zone,seq)` replay semantics or prevent a stale
   insert from following a newer delete. Repeated Copy also reserves capacity
   again; CAP-1's kernel account tests are not a proof of node accounting.
5. **Serving progress remains bounded by visited peers, not by fenced generation.**
   `WalkForwards` tests a kernel helper. It is not the serving path. A forwarding
   mutex fixes concurrent access, not FWD-2 generation progress.
6. **Copy/membership/rebalance are not a single activation transaction.** Parent
   materialisation, staged grafts, local aggregate updates and topology decisions
   need an integrated model. The ingress checkpoint fence closes the identified
   ingress windows; it is not an exhaustive crash proof of all node mutations.
7. **Operational limits remain operational.** Retry has no terminal disposition;
   accepted work is retained instead of discarded. Mirror rate estimation,
   admission/capacity under peer traffic, and join publication after grace still
   need workload validation. W1 and balloons remain intentionally unwired.

These are not cleanup candidates. The default node executable now uses the new
cluster path; `-legacyRuntime` explicitly selects the older compatibility path.
The following implementation record supersedes these gaps only for the new path.

## Durable cluster implementation and current evidence

- HashiCorp Raft commits topology plans, pending spawn proposals, participant
  fences, receiver receipts, aborts and activation. Voters are distinct from data
  owners. Reads commit a quorum barrier; local leader belief is insufficient.
- Each data owner uses atomic, fsynced Bolt transactions for records, request
  receipts, ordered mutation history, staging, fences and activation. Full source
  inventory at freeze includes zones created during the initial copy.
- Duplicate insert/delete requests retain their original outcome across handoff;
  an old put cannot resurrect a newer delete. Snapshot-overlap and mirror replay
  validate operation identity and sequence. Missing sequence numbers fail closed.
- A source never thaws on timeout. Only a committed abort or activation removes
  its durable fence. GC requires a matching receiver certificate and decision.
- The executable defaults to this path. HTTP data/control adapters, owner routing,
  direct reads, aggregate reads, join, leave, startup recovery and autoscale plan
  registration invoke it. Spawn registration cannot change the validated delta.
- A quorum-bound storage identity prevents a fresh empty volume from silently
  replacing an existing owner, including in generation one. Existing nonempty
  legacy WALs are refused pending explicit migration. Voter hosts cannot be
  automatically drained and terminated through the data-owner leave operation.
- Capacity admission includes encoded keys/values for records, history, receipts
  and staging, plus the replay-ledger bytes reserved for activation. A receiver
  cannot certify readiness and then discover that activation exceeds its admitted
  capacity. Failed admission rolls back the data transaction. This is
  not a bound on B-tree pages, Raft log size or filesystem overhead.

Passing evidence includes real HTTP + TCP Raft + Bolt join/delete/replay,
concurrent joins, complete process-object shutdown/reopening, lost-disk refusal,
source/receiver disk reopening across a handoff, dropped certificate response,
late-created zones, stale owners, capacity rollback and a three-voter partition
with quorum recovery. Race checks of cluster, node startup and indexus pass.
The tests simulate process restart by closing/reopening stores; they do not
simulate kernel power loss or storage hardware that lies about fsync.

The initial LONG legacy simulation failed convergence scenarios. Its convergence
harness now invokes the actual durable protocol, preserving non-loss and unique
ownership assertions. The disconnected-halves fixture now checks acknowledged
work, refusals and replay after reunion; it does not assume independent ownership
activation without quorum. Producers use the same startup readiness boundary as
the HTTP server. These fixture changes are recorded as R2.

## Remaining verification and operational boundaries

- Ordinary tests and vet pass. Race checks and LONG scenario evidence are
  recorded below; scenarios remain bounded exploration, not an exhaustive proof.
- Metadata is quorum replicated; user data disks are not. Losing a data disk
  requires restoration, not promotion of an empty node. Consensus TCP assumes a
  trusted network; deployment TLS/authentication policy needs separate validation.
- Transactions conservatively fence all current data owners. An unreachable
  source blocks activation. No availability claim during minority partitions.
- HTTP currently bounds one message to 32 MiB; snapshot/query pagination and
  large-dataset workload validation remain necessary. Query reconstruction reads
  authoritative shards and is not a cross-shard transactional snapshot.
- Operation receipts and transaction history are retained for replay/recovery.
  Data admission bounds their encoded data cost; retention/compaction policy and
  metadata-log capacity are not yet a production operating envelope.
- Ordinary quorum reads now clone typed state instead of JSON round-tripping
  all historical fences. Reconcile skips disk writes only when a read transaction
  proves there is no new activation/abort to apply. These measured R3 changes are
  separate from behaviour-preserving cleanup.

The baseline gaps are not solved by flags. In particular, inventing an in-memory
`durable=true` flag or treating a successful RPC as a durable generation would
conceal, rather than satisfy, the requirements.

## Entity and legacy decisions

| Entity / path | Verdict | Reason |
| --- | --- | --- |
| ID, View, TopologyStore, ValidatePlan | KEEP | One ownership law and local generation CAS; do not duplicate XOR geometry |
| Machine / Account | KEEP | Physical admission belongs to a single account; node wiring still needs reconciliation |
| ZoneHandoff / activation components | KEEP | Tested kernel state transitions; integration gap is explicit |
| Collection / Set / local ownership tree | KEEP | Storage and aggregates, not ownership authority; replacement semantics are real |
| Queue / Element | KEEP | Runtime's single retry owner; delete and root must survive retry |
| Gate.parked public methods | COMPATIBILITY | No production retry caller remains; preserve public API in this cleanup |
| Node.component / commitActivation / releaseParkedWrites | DELETE | No production or test caller/assignment; misleading dormant state and a lossy replay path |
| activateVNodes | MOVE to tests | Test fixture, not a deployed activation path |
| weightedZone / residualExclusiveZones / knownPeerNames / knownPeerIDs / closestKnownPeer | DELETE | Unused old scaling/planning residue |
| placementParent / delegatedCover / hasStaged / clearStaged / releaseCopied | DELETE | Private helpers with no callers |
| ghostedPeer / contactByName / latestZoneSnapshot / applyZone | DELETE | Private recovery/routing helpers with no callers; keeping them did not provide recovery |
| Legacy snapshot importer | KEEP | An observable supported input path; deletion would change behaviour |
| Public protocol aliases and named invariant tests | KEEP | Preserve API and safety coverage; no blanket export/test removal |

The accepted cleanup list and generated AST maps are under `.local/`. Cleanup
removes dead paths; it does not change public API, wire format, live error
identities, logging semantics or kernel mathematics. Correctness fixes above are
R2 and are recorded separately from this R0/R1 deletion pass. The subsequent pass is recorded below; independent safety tests remain distinct.

## Cleanup after durable integration

A separate source snapshot under `.local/audit-protocol/` precedes this pass.
Removed unused peer `postJSON`, issuer `runInstances` / `runLocalSpawn`, the
private `Collection.bumpSeq`, and runtime `transferToPeer` / `path` indirections.
Tests call the real operations directly. Shared peer and server HTTP paths now
encode/decode inserts/deletes and transfers/copies once, preserving their distinct
headers, accepted statuses, error identities and retry behaviour. Two spawn tests
that only invoked the same complete topology-digest test were removed; the
original digest property and fuzz test remain.

Unused single-zone RPC variants introduced during the durable implementation
were removed after batch preparation/certification became the sole coordinator
path. Named kernel invariant tests, public aliases, legacy import and the explicit
compatibility runtime remain: removing those would change supported behaviour.
The new consensus/data implementation adds code overall; cleanup reductions are
measured against the separate corrected snapshots, not claimed as a net shrinking
of a repository that previously lacked this protocol.


The final naming and component review is in
[the cleanup review](../cleanup-review.md). Delayed control requests
cannot recreate staging or a source fence after a locally persisted terminal
decision. Batch disk preparation/certification is atomic, including capacity
admission; its rollback and mirror-progress replay have dedicated tests.


## Final verification record

Logs are retained under `.local/implementation/`.

| Check | Result / evidence |
| --- | --- |
| `go test ./...` | PASS, `normal-final.log` |
| `go vet ./...` | PASS, `vet-final.log` |
| Full ordinary `go test -race ./...` | PASS before final delayed-control/leave corrections, `race-final.log` |
| Race after delayed-control corrections | PASS for cluster, indexus, cmd/node and adapters, `race-changed-final.log` |
| Leave retry after committed abort | PASS, three race repetitions, `leave-final.log` |
| Kernel and model checker in LONG mode | PASS, `kernel-long-final.log` |
| Real durable simulation under race | Two-node conservation and delete pass, `simulation-race-final.log` |
| First thirteen LONG scenarios | PASS in `long-batched.log`, before disk-batch refinement; later failures in that log are retained |
| 4,000 rows / 200 collections / seven nodes | PASS after disk batching, exact XOR oracle and total, `large-disk-batch.log` |
| Writes during joins, loss, partition/reunion, reads, backpressure, path fill | PASS, `long-remaining-final.log` |

All twenty top-level LONG scenarios have passing evidence across these runs.
There was no single uninterrupted all-green final LONG run: corrected scenarios
were rerun separately. The earlier large-burst timeout and premature-startup
fixture failure remain in the old logs rather than being erased.

The mixed workload retained all 2,463 rows (1,000 preloaded plus 1,463 acknowledged
concurrent writes); 37 concurrent attempts were refused. The 50% transfer-loss
case retained all 800 rows after 117 injected dropped transfers. The aggregate
watch observed the durable freeze interval and recorded no contradiction.
These numbers describe the exercised workloads, not production throughput bounds.

Cleanup review: [scope and entity decisions](../cleanup-review.md). Final AST
snapshot: 19 packages, 214 Go files, 20,312 production LOC and 21,177 test LOC.
The historical -223/-256 attribution is superseded by the corrected
[measurement record](../refactor-measurements.md), including the later LONG failure. User changes from before the audit
are preserved. No commit, pull request or deployment was performed.
