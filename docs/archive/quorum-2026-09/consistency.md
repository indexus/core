# Consistency

## One write leader, inside one view

For one zone and one topology generation, exactly one vnode is `RoleActiveOwner`. The others are staging, residual, or forward-only.

That is `HND-3` as proved: `RoleFromView` on a single view. It is not yet a proof that two processes on two generations cannot both accept writes. Mesh-wide exclusion needs the topology fence (`TOPO-2` across machines), which is still open.

## Forwarding

After activation a read follows the `FORWARD_ONLY` trace, bounded by `MaxForwardHops`. The trace does not serve residual bytes. Correctness does not depend on the trace TTL (`FWD-1`).

A redirect moves to a newer generation or resolves the owner again. It does not cycle. Hop count is only a bound (`FWD-2`, still a gap as a multi-generation test).

## Stale routes

A read path that returns to a node already on it is an error, not an empty set. An empty set would read as a truth.

## Parents and children

`owner(parent)` and `owner(child)` are independent XOR evaluations. A child marker is not an ownership table.

## Physical load

```text
P(m) = Owned + Residual + Staging + ReservedIncoming
P(m) ≤ C
```

Every write that increases `Owned` is an admission, not only handoff reservations. A normal insert at `C` is refused. Reserved bytes become staging without being counted twice. Load does not rewrite the owner (`CAP-1`).

## What a multi-zone read is not

Per-zone consistency is not a global snapshot.

A walk of a parent, its children, and several collections may observe different instants. Indexus does not promise one timestamp across zones unless a caller asks for an explicit snapshot or watermark. That mechanism is not part of the kernel proof. See [query.md](query.md).
