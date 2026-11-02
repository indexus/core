# Distributed runtime implementation

Status: quorum metadata, durable data, HTTP/startup, join/leave, and persisted
spawn-plan integration implemented. Ordinary, race and selected LONG reruns pass;
all twenty LONG scenarios have passing evidence across the audit runs. The
cleanup review and exact validation scope are recorded in runtime-audit.md.
Explicitly requested after the runtime audit.
This is R2 protocol work, before the final R0/R1 cleanup. No deployment is implied.

## Authority and failure model

Use HashiCorp Raft for a durable, quorum-committed topology/transaction journal.
The control-plane voter set is distinct from `V_active`: changing voting hosts
must never implicitly change XOR ownership. Do not invent a second consensus
algorithm. Data stays on its owning node's durable storage; metadata quorum does
not promise survival of loss of that data disk.

A minority cannot publish a topology decision. Existing owners may only write
under a recovered durable generation/fence. A topology transaction cannot commit
until all retiring owners have durably frozen and receivers have durably accepted
the final contiguous state. An old owner cannot self-unfreeze after a timeout:
only a committed abort or activation resolves its fence. Restart replays fences
before accepting client requests. A new coordinator resumes the committed
transaction; it does not guess from local membership contacts.

Each RPC and journal entry carries cluster identity, operation identity and base
generation/digest. Repeating a request must return the same decision or a typed
conflict. An ambiguous transport failure is retried with the same identity.

## Work sequence

1. Durable quorum metadata state machine: initialise once; validate proposed
   plan; store participant fences/readiness; CAS exactly once; explicit abort;
   snapshots/replay; reject stale digest and conflicting duplicate identity.
2. Per-node durable mutation/transfer store: ordered sequence, snapshot, staging,
   durable freeze, replay deduplication, watermark/digest certificate, activation
   and residual GC. Disk errors fail closed.
3. Node orchestration: owner-generation writes, transfer preparation, frozen
   final catch-up, durable activation reconciliation and crash recovery.
4. HTTP transport/auth adapters and startup configuration; join and autoscale
   must invoke this path. No production-only bypass or unconfigured self-owned
   view is allowed to masquerade as a member of an existing cluster.
5. Failure tests on real adapters: dropped ACK, duplicate/out-of-order mirror,
   donor/receiver/coordinator restart before/after decision, minority partition,
   stale writer, simultaneous proposals, absent quorum and disk-write failure.
6. Update verification scope, re-run normal/race/LONG suites, then finish cleanup
   and preserve a before/after neutrality record for R0/R1 changes.

## Sources

- [HashiCorp Raft](https://github.com/hashicorp/raft): maintained consensus engine.
- [Raft API](https://pkg.go.dev/github.com/hashicorp/raft): committed Apply,
  leadership verification, snapshots and membership operations.
- [Raft BoltDB store](https://github.com/hashicorp/raft-boltdb): durable log and
  stable store. Node data transactions also require atomic durable storage.

## Integration constraints

The old runtime's optional SyncAppend, string WAL replay, in-memory staging and
self-only startup are not evidence for this path. Existing formats need explicit
migration or a refusal; silent reset of corrupted storage is forbidden.
Registration/discovery is an address book. It cannot activate a vnode.
Quorum commitment alone is insufficient to fence an isolated previous owner:
the durable source freeze is mandatory, with no time-based unilateral thaw.

## Local configuration

Requires Go 1.26 because the selected Raft BoltDB adapter requires it. A new
single-voter development cluster can start with:

```sh
go run ./cmd/node -name AAAAAAAAAAAAAAAB -cluster demo -storage .data/a -p2pPort 21000 -raftBind 127.0.0.1:31000
```

A joining data node uses the same cluster identity and an authority endpoint:

```sh
go run ./cmd/node -name AAAAAAAAAAAAAAAC -cluster demo -storage .data/b -p2pPort 21001 -monitoringPort 19001 -topology http://127.0.0.1:21000
```

For three metadata voters, all participants receive the same ordered
`-topologyVoters name=host:raftPort,...` and matching ordered
`-topology http://host:p2pPort,...`. The first listed voter is the initial data
owner; each voter uses its own fixed `-raftBind` and durable storage directory.
Never bootstrap another independent quorum for an existing cluster identity.
Control voter membership reconfiguration is not automated by data-owner join or
leave. Voter hosts therefore refuse automatic drain/termination.

Preserve `.data.db` and `.consensus` alongside the configured storage prefix.
Existing legacy records are deliberately refused rather than implicitly migrated;
keep the old files intact until a reviewed migration has been performed.
