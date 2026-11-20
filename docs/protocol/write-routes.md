# Write routes: relay or direct

A client may send a write to any node. Two ways to reach the owner of its
zone exist side by side, as read policies do; the node behaves the same in
both, and the client chooses.

| Route | Behavior |
| --- | --- |
| `relay` (default) | The node that receives the write applies it if it owns the zone, and otherwise relays it once to the owner. The client needs no map. Every node the client writes through waits for the owner: one slow owner slows the writes of its zones on every entry (2026-11-20: 97 % of writes relayed, a stalled owner held writes on the whole cluster). |
| `direct` | The client writes to the owner it learned. Nothing waits on a third node; a slow owner slows only its own zones. The client keeps a small map of cells. |

## How a client learns owners

The answer to a relayed `POST /item` carries two headers:

- `X-Indexus-Owner`: the address of the node that applied the write;
- `X-Indexus-Owner-Cell`: that owner's cell as `mask/value`, 12 bytes each
  in hexadecimal. A key belongs to the cell when its zone ID `& mask ==
  value`.

A write applied where it was sent carries neither. The receiving node
computes the cell from the view it holds, only for a relayed write.

A `direct` client keeps the cells it was given and writes a key to the owner
of the most specific cell holding it, through any node when none does. A
cell learned replaces the cells it overlaps (a split gives smaller cells, a
fold a larger one). A route is a hint, never authority: a stale one reaches
a node that no longer owns the zone, which relays as in `relay` and answers
with the current owner. An owner that does not answer is forgotten.

Single-writer safety does not depend on the route: the owner's disk decides
(`writableIn`), whichever node the write came through.

## Verification

- `TestRelayedWriteNamesItsOwnerAndCell` (indexus): a relayed write names
  its owner and a cell holding the zone; a write to the owner names nothing.
- `TestRoutesFollowSplitsAndFolds` (cmd/experiment): the client map through
  splits, folds, malformed routes and a lost owner.
- `experiment load -route direct` uses it; `STEP_ROUTE=direct` on AWS. Not
  yet measured on AWS.
