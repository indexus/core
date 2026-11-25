# Anti-entropy partners

**Statut : actuel.**

Every replica keeps compact current membership records and retirement tombstones.
Their size depends on names, endpoints and retained identities; the historical
1.15 KB/vnode routing-map estimate does not describe the new format. The
[64-cache test](local-permissions-verification.md) measures its own JSON fixture,
not a universal size bound. Until 2026-11-15 each
maintenance round also *talked* to every known host, and to every host that
ever donated a certificate. That is N·(N−1) exchanges per round, made
sequentially by each node, and it was the last quadratic term of the control
plane.

The runtime now picks its partners the way Kademlia picks its contacts.

## Rule

Group the current holders by the length of their common prefix with this
vnode's ID, which gives at most 97 buckets. In round `r`, contact one member
of each non-empty bucket, rotating within the bucket by `r` and a per-vnode
salt. Also contact one host from the rotating list of current transfer contacts:
these may still be the only contact a stale peer has. The current runtime does
not reconstruct a former-certificate graph.

`mesh.GossipPeers` is the pure rule. `Service.GossipTargets` feeds it from the
current membership and current transfer contacts. `Node.meshMaintainContext` uses it on every tick.

## GOS-1

> In every round, for every source `s` and target `t`, the partner `s`
> contacts in `t`'s bucket is `t` itself or shares a strictly longer prefix
> with `t`.

A fact held by `s` therefore reaches `t` within `depth` rounds, whatever member
each bucket picks, where `depth` is one plus the longest prefix two vnode IDs
share. Exchanges are push-pull, so the same holds in the other direction.
Rotation adds coverage: each member of a bucket is contacted within `|bucket|`
rounds, so no peer, stale or slow, is starved.

The bound assumes that exchanges succeed. Under partition it gives no bound;
merging stays a join, so a healed partition converges like a late message.

Gossip carries membership records, not installed grants. A write is checked
against local permission, and a handoff runs between its participants directly.
An honest terminal departure announcement may justify collecting an already-issued
backup after a lost ACK; it still never authorizes a writer. See
[the exact terminal-receipt contract](local-permissions.md). GOS-1 is a liveness
and cost claim, not a safety claim.

## Measured

`TestGOS1_BucketGossipCrossesNetworkWithinTrieDepth`, synchronous push-pull,
six origins per row. "Spike" stacks seven eighths of the IDs under one hot
prefix, the lopsided trie that a burst of splits leaves.

| Shape | Vnodes | Depth bound | Worst rounds | Messages per round | All-to-all |
| --- | --- | --- | --- | --- | --- |
| random | 64 | 14 | 3 | 406 | 4,032 |
| random | 1,024 | 21 | 4 | 10,589 | 1,047,552 |
| spike | 64 | 41 | 2 | 775 | 4,032 |
| spike | 1,024 | 52 | 3 | 23,578 | 1,047,552 |

Per node, a round costs about log2(N) exchanges, and at most `depth` in a
lopsided trie, instead of N−1.

## Defect injection

| Injected defect | Caught by |
| --- | --- |
| Drop buckets deeper than 20 | `TestGOS1_EveryRoundContactsCloserToEveryTarget` only. Spread timing hides it: detours through shallow buckets still deliver. |
| No rotation inside a bucket | `TestGossipRotationCoversEveryMember` |
| No rotation of former holders | `TestGossipRotationCoversEveryMember` |

## Not done yet

The partner count is bounded; the payload is not. When a partner's
acknowledged version differs, the whole bundle is still sent, so a change still
costs about log2(N)·|K| bytes per node. The next step sends a difference and
lets the receiver check it exactly:

- The sender keeps the item digests of its last few bundles. Against the
  partner's acknowledged version `V`, it sends the added items and the digests
  of the removed items, labelled `V → W`.
- The receiver accepts the difference only if it holds the frame of `V`.
  It rebuilds `W` and checks its hash before remembering `W`. Otherwise it
  answers `NeedKnowledge` and gets the full bundle, as today. A lying peer
  cannot plant a receipt.
