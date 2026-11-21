# Durable local handoff

A topology merge does not transfer authority. Authority flips **atomically per
zone**, not per geometric region or vnode. A region (`token ∩ XOR cell`) is
only the planning envelope: because `id(z) = bits(location) || suffix(collection)`,
that envelope is a subtree, and transferring it as one grant would move a parent
with its children. The serving path therefore separates three facts:

- **DesiredOwner(z)** — XOR owner on the local view (`OWN-1`). A routing hint.
- **Authority(z)** — disk that may ACK `z`. The leaf grant's holder, replaced by
  the `To` of the latest `ZoneTransfer(z)` until the region certificate consumes
  that grant.
- **Residual(z)** — bytes still on the donor after `TRANSFERRED`. They have no
  authority; `CollectTransferred` may drop them only after the whole MigrationSet
  has flipped (`MIG-1`, `GC-1`).

```text
persist scoped intent and capture S (MigrationSet = zones in the region; source stays writable)
  → copy and mirror every zone in parallel (DAG-1: a parent may start once children are PREPARED)
  → bottom-up, in units of at most 64 zones, deepest first, most written first (FLIP-UNIT):
        FreezeZone(z)          fence only z
        final mirror of z; receiver certifies seal(z)
        EmitZoneTransfer(z)    irreversible, gossiped
        install-zone(z)        receiver mounts z live and ACKs its writes
        first installed zone   publishes activation (ACT-1, proof may be a zone)
  → FreezeRegion               no new zone may appear at the donor
  → stage / EmitCausal         one region certificate (consolidation)
  → install / CompleteCausal   CollectTransferred GCs residuals; compact ZoneTransfers
```

Copy and mirror of every zone may run in parallel. Only the authority flip
(freeze → `TRANSFERRED`) is bottom-up (`ZONE-2`). After `ZoneTransfer(z)` only
the receiver ACKs `z` (`ZONE-1`); other zones of the same MigrationSet may still
be copying or still live on the donor.

The source's local write transaction checks the per-zone fence and
`Authority.HolderOf(z)`. A racing write on `z` is either included through that
zone's `F` or refused after `FreezeZone(z)`. Unfrozen siblings stay writable.
The region certificate covers the whole geometric envelope, including zones
absent from both inventories, and is emitted only when every zone in the
MigrationSet is `TRANSFERRED` (`MIG-1`). `ZoneTransfer` records are compacted
out of the gossiped closure once that certificate is present: a certificate per
zone would explode residual cubes.

Each copy round reads only the moving region from disk and ships the mirror
backlog of many zones in one request and one receiver transaction. Diffuse data
puts one record per zone, so a round that paid one call and one transaction per
changed zone could not catch up with live writes; the batch is bounded (512
zones per request) and a failed batch rolls back whole. Per-zone freeze and
install are one zone per request.

While a MigrationSet moves, the source's XOR view already names the receiver as
DesiredOwner but Authority stays on the source until that zone's
`ZoneTransfer`. A node that receives a write therefore never pre-routes by the
view: it applies when `HolderOf(z)` is its disk and the zone is writable, and
otherwise forwards to `HolderOf(z)`. Pre-routing by view made a write bounce
between the two until their views merged, up to the 64-hop bound, for the
duration of the transfer.

A join warms every donor before completing any, then completes the donors in
parallel. Copy of all zones stays parallel; authority flips bottom-up inside
each donor. The joiner publishes its activation as soon as the first zone is
installed (`ACT-1`), with a grant proof or a zone proof. From that point writers
route to the joiner; a write for a zone still held by a donor is forwarded to
that donor. Between a donor's `EmitZoneTransfer(z)` and the joiner's
`install-zone(z)` there is no writer for `z`: that window is one zone's frozen
phase, independent of siblings and of other donors. A parent does not freeze
while a child in the same MigrationSet is still untransferred. New zones created
at the donor after their parent has flipped stay on the donor until their own
leaf flip; `FreezeRegion` then closes the door. The receiver serialises its
installs on its own disk. Regions not acquired by `Join` are pulled by
`Rebalance`. The frozen snapshots of a transfer live in their own bucket, not
in the causal state blob, so state reads and writes during a transfer stay
small. The warm capture reads its snapshot in a read transaction and persists
only the intent and the MigrationSet; each `FreezeZone` binds that zone's fence
to its final inventory. Source collection after the region install runs in
bounded batches off the join's critical path and resumes after a restart.

Retries preserve operation identity and mirror progress. A restarted warm copy
can refresh its snapshot boundary without resetting the receiver's persisted
sequence. A frozen zone uses its immutable inventory; a frozen operation uses
its immutable region certificate. A lost `install-zone` or region-install ACK
resumes the same `ZoneTransfer` / certificate; it cannot choose a different
successor. Diverging warm mirrors remain writable and resumable. Frozen zones
never thaw because of a timeout or a newer gossip view.

`PREPARED` bytes grant no write permission. `CUTOVER_READY` means certified through
F; it still does not authorize the receiver. Only durable `install-zone` (or the
region install), active vnode membership and the matching physical placement
permit ACK. Placement changes use the same grants but a separate host-successor
chain.

Concurrent overlapping transfers serialize at the holder of the consumed token.
Independent tokens can advance in parallel. `BuildActivationComponents` remains
a planning tool for coupled zones and spawn validation, not a global transaction.
The mesh scheduler flips authority bottom-up in small units (`FLIP-UNIT`,
`flipUnits` in `internal/mesh/flip_units.go`):

- A unit is at most 64 zones of one depth, neighbours in collection and
  location order. While it flips, only its zones have no writer.
- Deeper zones flip first, so a parent flips after every child of the
  operation (`ZONE-2`). Units of one depth hold no ancestor of each other; two
  flip side by side.
- Within a depth the most written units go first (the node's zone heat), so
  the donor sheds write load from the first units on.
- Each zone keeps its own durable state. A handoff cut anywhere resumes from
  the zones not yet transferred, whatever units they were in; a zone frozen
  and not yet installed is finished first by the retry (its fenced snapshot
  is returned again).

Before 2026-11-21 the waves were global (every leaf of the region, 512 zones a
batch, one batch at a time, in no useful order): a batch held its zones for
250 to 310 ms in the local benchmark, 60 ms now, for the same total time
(`BenchmarkJoinFinalPhase`, 4 096 zones). Next step:
[transfer-units.md](transfer-units.md).

Source GC requires durable receiver installation of the region certificate and
an irreversible source fence, and that every zone in the MigrationSet has
already transferred authority (`MIG-1`). It also verifies that no later
installed descendant grant has taken ownership of the same bytes on this disk:
a delayed old ACK cannot collect returned data. It need not wait for every
topology replica to converge. Certificates and the consumed-token fence remain;
acknowledged payload copies and, once collected, per-zone states are released.
A final activation may still be
pending, during which requests can be unavailable. The receiver retains the
certified grant, zone transfers and vnode identity, so publication is
reconstructible. A shadow inventory must refuse the read, not return empty.

A finished transfer is compacted. The receiver drops its per-zone states when
it installs the region certificate; the source drops them once residual
collection ends, which also compacts older databases during maintenance. The
record keeps the certificate and its `Emitted`/`Installed` flags, which replay
needs. The per-zone fences are no longer needed: the consumed token already
refuses the source (`AUTH-3`). A delayed `stage-zone` or `install-zone` for an
installed operation is ignored at the transfer level, never zone by zone:
otherwise it would mount old bytes over later acknowledged writes (`HND-2`).
`TestCompletedTransferIsCompactedAndLateZoneMessagesAreNoOps` reproduces that
loss without the guard. Kept, these states grew the control document with every
handoff the node ever took part in.

Recovery reads persisted intent, MigrationSet, `ZoneTransfer`, certificate,
install and placement state. It never infers authority from `view.Owner(z)==self`
alone. The old quorum workflow is archived; its local state-machine regression
cases remain test fixtures and are not an executable protocol.
