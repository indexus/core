# Invariants

Normative names. A test referencing an ID checks that statement only within its
exercised scenarios; passing tests are not a general mathematical proof. Bounded
model exploration must state its bounds and assumptions. The verification
checklist is [verification.md](verification.md).

Safety invariants tolerate zero mismatches. A single counter-example is a bug. Liveness and performance are separate and are marked as such.

## ID-1 — one 96-bit space

Zones and vnodes live in `{0,1}^96`. A `VNodeID` is that ID. There is no intermediate hash.

`ID(z) = bits(location) || bits(collection)` filling the rest of the 96 bits. A location is a prefix of its descendants.

One width: 96 bits are 16 characters of the alphabet `0-9A-Za-z-_` (6 bits each)
and 12 bytes. A vnode name and a collection name are exactly 16 characters; a
location is the root `@` or 1 to 16 characters; so every `ID(z)` is 12 bytes.
`tree.CheckName` and `tree.CheckLocation` enforce it wherever a name or a zone
key is decoded, in Go and in the SDK (`checkName`, `checkLocation`).

Implementation qualification (2026-11-02): `MergeEncodings` does not preserve
the documented collection suffix for some partial-byte depths. This is an open
ID-1 implementation gap, not a change to the target formula. Correcting the codec
requires versioning/migrating persisted addresses; see
[component-boundaries.md](component-boundaries.md#identité-des-zones-et-adresses-coïncidentes).

## ZONE-ID-1 — identity is collection and canonical path

A zone's identity is `(collection, location)`, with the empty location normalized
to root. Its 96-bit ID is a routing address, not a unique zone identifier.
A parent and descendant may have identical IDs; they remain distinct zones with
independent records, barriers, forwarding traces, transfers and activation proofs.
The zero address is a valid zone address. Vnode identity restrictions are separate.
Parent-before-child relations come from paths in the same collection, not from ID
equality or XOR distance. During a partial handoff coincident zones can have
different authority heads, even though their geometric owner in one view is equal.

## OWN-1 — pure XOR ownership

`Owner(z, V) = argmin_{v in V} ID(z) ⊕ ID(v)`.

The only inputs are the zone ID and `V_active`. Capacity, host, heat, network and child markers do not enter this function.

The reference is `internal/testoracle`, which materialises each distance and does not call production `View.Owner` or `XORCompare`.

## TOPO-1 — `V_active` is the only ownership topology

Two views with the same active set return the same owner for every zone. Host placement, routing tables, the peer registry and capacity do not.

`NODE-TOPO-1` is the node form: `Owner` reads the local certified topology replica. Registered peers, routing and acknowledged contacts are routes to that owner. They are not `V_active`.

`V_active` is never empty, and two active vnodes never share an id. Duplicate ids are rejected. An empty view has no owner.

## CRDT-1 — merge laws

For compatible valid histories, merge is commutative, associative and idempotent.
Conflicting identities or authority successors are refused; they are not resolved
by message arrival order. Pending dependencies are not active membership.

## CRDT-2 — eventual topology convergence

After topology mutation stops and all missing deltas are eventually delivered,
replicas expose the same active set and therefore the same pure XOR owner.
Frontiers never acknowledge a missing operation. There is no global generation.

## AUTH-1 — a single authority head for each key

For every key, including absent zones, valid certificates form one causal chain.
Each certificate partitions its consumed region completely without overlapping
outputs. Topology divergence cannot create a second head.

## AUTH-2 — a unique successor

A holder emits at most one successor for a token, including across restart and
concurrent handoffs. The source persists consumption before transmission. Retry
returns the same certificate; a conflicting successor is refused.

## AUTH-3 — only the installed holder ACKs

An ACK requires an installed unconsumed grant, an open region fence, active vnode
membership and matching disk placement. Gossip alone installs no grant. A
zero-writer interval is allowed; a stale routing view cannot authorize a writer.

All applicable outgoing fences are checked before accepting an installation.
A zone can appear in several historical transfers: an old `Installed` flag
cannot bypass a newer freeze or authorize an incoming transfer that has not
installed its own certified bytes. Full inventories refuse unconfirmed frozen
outgoing transfers; emission alone is not evidence of receiver installation.

## AUTH-4 — restart cannot restore consumed authority

Restart preserves emitted certificates and fences. No timeout or newer topology
reopens a consumed token. Only a later certified, durable install can return
writable authority to a former holder.

## ROUTE-1 — stale knowledge never grants authority

A stale view can route incorrectly. The receiver either holds current durable
authority, forwards along its successor chain, or refuses. It cannot ACK because
its local `Owner` result happens to name itself.

## CRDT-3 — Current cannot mutate the replica

`Current()` returns an isolated view. Changing its fields, adding or removing a
vnode cannot change the replica, its frontier or its proofs.

## ADD-1 and PLAN-CRDT-1 — ADD shrinks the prepared domain

For an existing vnode, adding competitors only shrinks its XOR cell. For a fixed
proposed ADD set and concurrent ADD-only growth of the base view, the currently
changed domain is contained in the initially changed domain. Current authority
must still be resolved: geometric inclusion never transfers a consumed token.
The mesh revalidates exact geometric regions, including empty zones.

## Legacy local topology contracts

`TOPO-2` and `TOPO-3` named kernel `TopologyStore.CAS` tests; that store was never wired to the runtime and was removed on 2026-11-13 (see the retired rows of [verification.md](verification.md)).

## PLAN-1 — `ValidatePlan` recomputes changes

A planner may only propose `ΔV = (Add, Remove)`. The changes are `{ z | Owner(z, V) ≠ Owner(z, V') }`, recomputed. Predicted owners from the planner are discarded.

## HOT-1 — a safe spawn is donor-only

`g(D) = 1 + max_{U ≠ D} LCP(D, U)`. A safe fork sits at `b ≥ g(D)`.

Its address is canonical: `J = D xor e_b`, so exactly bit `b` differs from
the donor. Among zones currently owned by `D`, `J` captures exactly those with
`z[b] != D[b]`. The current guard and this single-bit form are revalidated
against the current active view before authority moves; a changed guard forces
rebase.

If `Owner(z, V') ≠ Owner(z, V)`, then `Owner(z, V) = D`. Zero external steals. Not a statistical threshold.

This statement quantifies over the supplied set V. A peer's local validation
of its active view does not prove that V contains every relevant competitor.
`TestHotSplitGuardCannotCertifyAnOmittedCompetitor` exhibits local guard 0 versus
actual guard 1 and a key captured from the omitted peer. Extending HOT-1 to
incomplete P2P views requires a certified regional/lineage closure argument;
that argument is not implemented by checking a local digest or observing zero
`StolenRows`. Exclusive durable write authority is a separate invariant.

`TestCompleteViewHotWavesCommuteWithoutExternalCapture` checks four same-view
waves, 32 final vnodes and every leading-byte key in forward/reverse add order.
It qualifies the complete-view case, not the omitted-competitor case.

## HOT-2 — a safe split may be impossible

If no legal fork reduces pressure, the result is `ErrSafeSplitInsufficient`. No spawn, no reservation, no topology write.

## REG-1 — a regional ADD stays inside its region

`R = p*` is the set of ids that share prefix `p`. The region is ownership-closed when every zone in `R` is owned by a vnode that lies in `R`.

A zone outside `R` keeps its owner.

## CAP-1 — physical load is a hard cap

`P(m) = Owned + Residual + Staging + ReservedIncoming` and `P(m) ≤ C` at every step. Every write that increases `Owned` is an admission, not only a handoff reservation. Reserved bytes become staging without being counted twice. The kernel `Machine` ledger once tested against this rule was never wired to the runtime and was removed on 2026-11-13; the durable store below is the enforcement.

The durable store enforces this budget on encoded data keys/values, receipts,
mutation history, staging and retained snapshot payloads. Bolt page allocation,
filesystem overhead and control-proof metadata are outside that counter. A hard
whole-filesystem quota is not implemented; deployment needs separate headroom.
With `storage.engine: "zonelog"` a record row counts what zonelog stores
(header, metrics, payload) instead of its JSON, for writes and bulk batches
alike.

## MOVE-1 — a host move preserves ownership

Moving a vnode from one machine to another keeps its ID and `V_active`. Every zone keeps its owner.

## MOVE-2 — one serving disk per physical placement

MOVE transfers grants before publishing the unique placement successor. Staging
or knowing the vnode ID does not make a second disk writable.

## HND-1 — CUTOVER_READY is not ownership

Snapshot, copy, mirror, freeze and staging do not add a vnode to the certified active set. A new vnode becomes a routing participant only through its certified activation. Writable authority additionally requires local grant installation and matching placement. `PREPARED` and `CUTOVER_READY` named phases of a kernel handoff pipeline that was never wired to the runtime and was removed on 2026-11-13.

## HND-2 — an ACKed write survives

If a write was acknowledged before or during the handoff, its effect and replay receipt survive cutover, subject to subsequent acknowledged updates/deletions. Disk-cut tests and a bounded independent model check this obligation; neither proves all interleavings.

With the zonelog store (docs/storage/zonelog.md, not wired), the mirror is
proved complete in another way than today's per-zone counter. The store has
one sequence for all its zones, so a zone's mutations are a subsequence with
gaps. A tail is the mutations of the zone with seqs in `(After, Through]`,
read from log frames that follow each other without a hole; the receiver
applies a tail only when its `After` is the `Through` it last recorded, in the
same frame as the mutations. Tails that join are therefore every mutation of
the zone, once each. After the final tail both sides compute the seal of the
zone (a digest of its live records in key order) and the receiver installs
only when they are equal. The interval check finds a lost, repeated or
reordered tail; the seal finds a lost mutation inside one. The receipt of a
write that was replaced before the handoff does not move: see RETRY-1.

## RETRY-1 — a retry is recognised inside a stated window

zonelog only; today's store keeps every receipt and states no window
(consistency.md). A retry returns the first result and changes nothing when:

- the stored record is still the one its request wrote, for as long as it
  stands, on any disk the record moves to;
- the request's write was replaced since, and its receipt is kept: the last
  262 144 writes of the store or 24 hours, whichever reaches further back
  (both configurable), on the disk that took the write;
- its bytes equal the stored record.

A request id reused with other bytes is a conflict while the record is still
that request's. Outside the window a write that names the seq of the record
it read is refused when the record has another seq; a write that names none
is applied. So a late blind retry can put an old value back over a newer one;
a guarded one cannot.

## HND-3 — single writer despite divergent views

AUTH-1/2/3 establish exclusion independently of topology convergence. Different
processes may route from different views; none can reopen a consumed disk grant.
Bounded checks do not amount to a proof of every unbounded execution.

## REC-1 — crash recovery around durable intent

Before durable capture, the source remains writable. After capture, retry resumes the recorded transfer; after freeze, the affected region stays fenced; after emission, the consumed token cannot be restored. Install mounts bytes and authority atomically. Recovery resumes these phases without electing a replacement for a lost disk.

## HND-4 — freeze partitions the log

Mutations `≤ F` are applied on the receiver. Mutations `> F` are not acknowledged by the donor. A write that races `FreezeZone(z)` is on one side or the other of that zone. It is not lost in between. Sibling zones keep their own `F`.

## MIR-1 — mirror convergence is operational

`ρ = λ_incoming / μ_mirror` describes the operational target. The causal implementation checks shrinking backlog over a bounded four-pass mirror attempt and refuses freeze while the backlog stays above a floor (256 mutations or one twentieth of the region's zones) without shrinking. A backlog under that floor freezes: under sustained writes the backlog never reaches zero, and the frozen catch-up of a bounded backlog is short, whereas refusing forever would make a loaded region impossible to split. This heuristic is not a measurement or theorem about long-term ρ.

## ACT-1 — activation proves acquisition inside its cell

An activation proves, against its observed causal dependencies, that its holder
has installed at least one certified grant **or one transferred zone** meeting
its XOR cell; every grant or zone in the proof must meet the cell. Complete
coverage is not required: the remaining zones stay with their current holders,
who keep acknowledging, and a request that reaches the active vnode for a zone
it does not hold is forwarded along `Authority.HolderOf` to that holder. The
vnode acquires the rest of its cell through the same handoff protocol (`Join`,
then `Rebalance`). A zone is therefore without writer only during its own
frozen phase, never while a sibling is being copied. A grant larger than the
cell is a valid proof; a single-point zone cube that intersects the cell is
also a valid proof. Maintenance returns excess grant area to its XOR owners.
Later ADDs can only shrink the cell. If an acquired grant or zone has already
moved onward, the historical proof does not reopen it; the installed authority
chain remains decisive for ACKs. Uncertified staged bytes cannot activate a
vnode.

An active vnode holding part of its cell owns the whole cell in every merged
view (`OWN-1`) while writable authority for the missing regions is elsewhere;
routing by view is a hint and never authorizes an ACK, which is why writes
follow authority rather than the view (see `handoff.md`).

## ACT-2 — activation components cover the plan

`⋃_i Changed(C_i) = Changed(Plan)`. An allowed activation of `C_i` does not apply a transition that belongs to `C_j`.

## DAG-1 — kernel scheduling model: bottom-up on PREPARED

A changed child that is `PREPARED` lets its parent start preparing. An unchanged child does not block. Siblings and independent branches run in parallel. The kernel scheduler that implemented this (`DAG.ReadyToStart`) was never wired and was removed on 2026-11-13.

The scheduler starts a parent once changed children are `PREPARED` (mirror converged), not when they are frozen. Copy of every zone in a MigrationSet may run in parallel; only the authority flip (`FreezeZone` → `TRANSFERRED`) is the later bottom-up wave (`ZONE-2`, `FreezeLevels`).

## ZONE-1 — atomic authority flip per zone

After `ZoneTransfer(z)` is durable, only the receiver may ACK writes of `z`.
The donor is `FORWARD_ONLY` for `z` even while it still holds residual bytes
and even while sibling zones of the same MigrationSet are still live on the
donor. A vnode, a geometric region and a parent-plus-children subtree are not
the unit of transfer.

## ZONE-2 — parent flips after its MigrationSet children

A parent zone in a MigrationSet becomes eligible to freeze and transfer only
after every descendant of that parent that is also in the MigrationSet is
already `TRANSFERRED`. Independent leaves and branches may flip in the same
`FreezeLevels` wave. Snapshot of a parent is its direct payload plus child
markers; it does not carry child bytes.

## MIG-1 — region certificate and residual GC close the MigrationSet

`EmitCausal` (the region certificate) and `CollectTransferred` (residual GC)
run only when every zone in the MigrationSet is `TRANSFERRED`. Zones created
in the envelope during the migration join the MigrationSet at write time and
must flip before the certificate. The certificate consolidates the
`ZoneTransfer` records; it is not itself the per-zone authority flip.

## HIER-1 — materialise is a parent mutation

A child materialised before the snapshot is in the snapshot, between snapshot and freeze is mirrored, and after freeze is parked. No child marker disappears.

## FWD-1 — residual is never authoritative

The kernel forwarding table that FWD-1 and FWD-2 were tested against was never wired to the runtime and was removed on 2026-11-13; the rules below describe the causal serving path.

After cutover the donor is `FORWARD_ONLY`. Residual bytes are not a read. The serving path follows current authority proofs. A fresh routing `Owner` alone cannot authorize a read. Correctness does not depend on the trace TTL.

## FWD-2 — forwarding makes progress

Forwarding follows authority successors. It never treats a topology generation as permission. The hop bound terminates requests; it does not guarantee availability through arbitrary chains.

## AUTO-1 — autoscale order

```text
host imbalance a move can relieve  → MOVE
intrinsic vnode heat               → HotTrie
donor-only split impossible       → Regional ADD
a zone that cannot be cut         → atomic overload
no pressure                       → noop
```

Checked by cases. Process spawn requires a validated, durably reserved intent; no fallback invents a second XOR plan.

## MUT-1 — ordered coverage through F

`seq` increases. Snapshot is `seq ≤ S`. Mirror is `S < seq ≤ F`. After cutover, new writes are `seq > F`. Snapshot and mirror together contain every mutation up to `F`, once.

## MUT-2 — replay is idempotent

Applying `(zone, seq)` twice has the same result as applying it once. Reconnect and duplicate delivery must not double-apply.

## GC-1 — residual is deleted only after durability

Residual bytes may be dropped only when the receiver's state through `F` is durable, the receiver grant installation is durable, and the old donor is irreversibly fenced `FORWARD_ONLY`. Disk pressure is not a reason to skip that. A delayed install ACK must never
collect bytes belonging to a later installed descendant grant on the same disk.

## AUTO-2 — time to exhaustion

When growth is positive, `T_exhaust = (C - current) / growth`. Scale may start when that time is inside `k` scale intervals. Zero, negative and unknown growth, and a single spike, do not pin the decision. This is a deterministic clock test, not a safety invariant of ownership.

## EXP-1 — balloons are advisory-only

Retired 2026-11-13: the balloon planner was never wired to the runtime and its code was removed; skeleton refinement is not implemented either. See [cold-reconfiguration.md](cold-reconfiguration.md) for the design.

## Node wiring

These are not kernel mathematics. They check that the product calls the kernel.

| ID | Statement |
| --- | --- |
| NODE-OWN-1 | CRDT writes check durable authority; the older kernel wiring tests check pure XOR dispatch without tree exceptions. |
| READ-1 | Authoritative inventories require installed, current disk grants. Missing/frozen shards are errors; cached summaries are advisory. |
| NODE-TOPO-1 | `Owner` reads a certified local view. The registry is only a route. |
| SCALE-WIRE-1 | Autoscale persists the exact validated plan and causal frontier as an intent; only certified activations affect the active set. |

## AGG-1 — versioned parent summaries

Parent totals are derived caches. A child publishes an absolute versioned
contribution; the parent replaces that child, never adds a bare delta. The
written zone folds after durable apply; same-vnode ancestors fold on the next
Update, never on the write path. Remote edges coalesce, ACK and retry. A missing
message is not zero. `GetAggregates` answers only for owned locations.
