> Historical review of the pre-CRDT cleanup. Current state owners and protocol
> are described in [the causal audit](protocol/runtime-audit.md). Numerical
> corrections and isolated pass measurements are in [the measurement record](refactor-measurements.md).

# Runtime audit and cleanup review

This work starts from the user's uncommitted repository migration, not a clean
checkout of HEAD. `.local/audit-start/source.tgz` preserves that starting point.
No pre-existing migration files were reset. The distributed runtime is a
correctness implementation (R2), not a behaviour-neutral cleanup.

## Boundaries and state owners

| Component | Responsibility | Decision |
| --- | --- | --- |
| `internal/protocol` | XOR ownership, plan validation, local CAS and mathematical state transitions | Preserve kernel and independent invariant tests |
| `internal/cluster.State` | Replicated topology decisions and exact spawn proposals | One authority; no gossip activation |
| `internal/cluster.DataStore` | Durable rows, request receipts, fences, staged bytes and activation | One disk transaction owns each transition |
| `internal/cluster.Coordinator` | Resume transfer work against the committed intent | No second ownership rule |
| `indexus.Node` | Route, expose APIs, meter and reconstruct derived trees | Tree coverage is not ownership authority |
| HTTP/peer adapters | Decode, invoke, encode and preserve error identity | Merge duplicate transport paths |
| Legacy runtime and snapshot importer | Explicit compatibility with existing APIs/formats | Keep; deletion changes supported behaviour |
| Model checker and XOR oracle | Independent reference and state exploration | Keep independent; sharing implementation would weaken them |

The legacy runtime is selected explicitly. Its older transfer acknowledgement is
not a durable certificate. The default executable uses the cluster runtime.

## Neutral cleanup (R0/R1)

- Delete fifteen uncalled private recovery/planning/handoff helpers, their unused
  data type and the never-assigned `Node.component`. Move the topology fixture
  into tests; it was never a production activation path.
- Delete unused HTTP/issuer wrappers and Node/Collection pass-through methods.
- Merge peer insert/delete and copy/transfer transport, preserving method headers,
  accepted status codes, error identities and acknowledgement edge cases.
- Merge server decoding/encoding for the corresponding pairs of handlers.
- Name routing and local application separately: `routeInsert`, `routeDelete`,
  `applyLocalInsert`, `applyLocalDelete`, `hasLocalTreeCoverage`.
- Remove unused single-zone RPC variants introduced during implementation after
  batch preparation/certification became the sole coordinator path.
- Remove two tests that literally called the same spawn-digest test. Keep the
  original readable test, its fuzz exploration and distinct failure scenarios.
- Correct audit tooling: review actual files over 400 LOC, not whole packages
  mislabelled as files; classify durable state owners explicitly.

Public compatibility aliases, authentication helpers, encoding helpers and
lock-held tree traversal remain. Their short bodies have a distinct responsibility.
The legacy contact resolver is not renamed to “owner”: its old suspended-peer
fallback does not warrant that stronger name.

Neutrality applies to the items above, not to the full change set. The correctness
work changes durability, ACK semantics and startup; batch disk operations change
performance and atomicity. These need separate review if the work is committed
as a series. No commits or pull requests are created by this audit.

## Correctness and performance changes tracked separately

The runtime audit lists the original admission, retry, freeze and mirror fixes.
Additional integration fixes cover root rows (global or partial tree), receiver
activation capacity, immutable disk identities, terminal error preservation,
bootstrap discovery through non-voters, and delayed control requests after a
terminal decision, and retrying departure after a committed abort. Terminal decisions are recorded durably so an old preparation
cannot recreate staging after activation, or refreeze an aborted source.

Performance changes use typed metadata copies, a read-only reconcile fast path,
filtered query scans, grouped control messages and atomic disk preparation and
certification batches. Every batch still validates all zones and checks physical
admission before committing. Failure rolls back the whole disk batch; replay
keeps the receiver's persisted mirror progress.

## Measurement

The historical aggregate of 479 lines is withdrawn: its snapshots mix correctness
and cleanup. See [the measured eight-pass review](refactor-measurements.md) for
reproducible scope, per-pass changes, test preservation and the LONG failure.
The isolated series removes 182 production LOC, adds nine test LOC and removes
51 branches. Protocol migration is accounted for separately.

## Validation and limits

See [runtime-audit](protocol/runtime-audit.md) for evidence and remaining
operating limits, and [distributed-runtime](protocol/distributed-runtime.md) for startup
and recovery. Simulation assertions cover acknowledged-data conservation and
unique XOR placement, not equal load across arbitrary random node identifiers.
Process restart tests reopen real stores; they do not emulate power loss or a
storage device that violates fsync. Metadata quorum does not replicate data disks.
