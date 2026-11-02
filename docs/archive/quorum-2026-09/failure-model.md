# Failure model

Invariants such as `HND-2` ("an acknowledged write survives") are only as strong as this model. They are not promises about every way a machine can disappear.

## Runtime status

The default executable now uses the durable cluster path described in
[runtime-audit.md](runtime-audit.md). Its ACK follows the owning node's atomic
fsynced data commit at a quorum-observed topology generation. `-legacyRuntime`
retains the older ingress-queue contract and must not inherit these claims.
Workload validation and the deep cleanup remain in progress.

## What an ACK must mean

A write is acknowledged only after it is in the durable log of the current write leader for that zone, at the leader's topology generation. The durable data log and records share one Bolt transaction. Memory alone is not an ACK. Client retries must retain a globally unique `request_id` for the same mutation; reusing it for different payloads is a conflict.

## Covered

| Fault | Expectation |
| --- | --- |
| Process crash, then restart of the same disk | Role comes from the persisted view (`RoleFromView`). A persisted intent is not aborted. An ACK'd mutation is still in the log. |
| Receiver restart during copy or mirror | The pipeline may abort. `V_active` does not change. The donor remains the leader. |
| Duplicate delivery of the same `(zone, seq)` | Kernel proof plus the durable-store handoff/restart test: identical replay is a no-op; a conflicting replay or hole is refused. |
| Donor crash before ACK | The client did not get an ACK. The write may be absent. Retry is the client's job. |

| Network partition | Only a metadata quorum can publish a generation. Every source must durably fence before activation. A node unable to observe quorum refuses data RPCs; availability is not promised. |

## Not covered

| Fault | Expectation |
| --- | --- |
| Reordering that breaks contiguous `seq` | The mirror refuses a hole. It does not invent the missing mutation. |
| Loss of the donor's disk | An ACK that only existed on that disk is gone. User data is not quorum replicated. |
| Loss of the receiver's disk before activation | The donor still holds the authoritative bytes. Residual on a third machine is not a substitute. |
| Both machines lose their disks | Not survived. |
| A Byzantine node | Out of scope. Peers are crash-faulty, not malicious in this model. |

## Crash model

Crash-recovery with durable local user data and a quorum-replicated metadata state machine. The process may return with the same disk. A replacement empty disk is refused by its quorum-bound identity.

## Network

Messages can be delayed, duplicated, and dropped. A hop limit stops a forward loop. It does not order the network.

## What this model refuses to claim

`HND-2` does not mean "the write exists on two disks". It means the ACK'd bytes stay in the authoritative state of the leader across a handoff abort and a restart that still has the log.

`HND-3` requires an old owner to remain fenced across activation, even if that owner has not yet learned the new generation. Local membership discovery cannot reopen it.

Legacy in-memory simulations do not establish disk durability. The disk-backed quorum and handoff tests supply bounded evidence for their explicitly exercised fault points; they do not model power loss or Byzantine storage.
