# Failure model

**Statut : actuel, en partie obsolète.** Il cite encore Bolt ; le moteur est zonelog. Voir [stockage-et-verrous.md](../architecture/stockage-et-verrous.md).

The CRDT runtime assumes crash-recovery peers and storage that honors successful
Bolt commits and fsync. Peers are authenticated when configured, but this is not a
Byzantine protocol: authority proofs are not a permissionless consensus scheme.

An ACK means that the current authority's disk committed the mutation and its
retry receipt. Records, tombstones and receipts cross a handoff through a certified
snapshot and contiguous mirror. Receiving topology knowledge alone never writes
a grant into the receiver's installed authority set.

| Fault | Contract |
| --- | --- |
| Process restart with the same disk | Resume persisted warm copy, freeze, successor and install; retain ACKed mutations |
| Lost or duplicate control response | Retry the same operation and certificate; no second successor |
| Reordered activation delivery | Keep dependencies pending; do not acknowledge holes in the frontier |
| Missing certificate ancestor | Refuse the incomplete batch; request proof closure again |
| Partition | Existing unfrozen holders can continue local writes; handoffs wait for required holders; views may diverge |
| Reunion and quiescence | Eventual delivery makes active sets converge; reconciliation follows current authority chains |
| Receiver not ready or missing shard | Return an error, never manufacture an empty authoritative answer |
| Permanent loss of current holder's disk | No automatic takeover or reconstruction of its only copy |
| Byzantine peer or dishonest storage | Outside the model |

Neither topology gossip nor the former metadata quorum replicates user data.
If the only current holder disappears before transferring authority, another
partition cannot elect itself writable. No timeout, clock expiry or discovery
message overrides that restriction.

The disk identity is bound into grants and placements. An empty replacement is
not the old holder. Existing quorum or legacy storage is not silently imported or
replaced: the formats require explicit migration and the executable refuses a
quorum storage prefix when starting a fresh causal store.

Tests reopen real databases at transfer boundaries. They do not emulate power
loss, filesystem corruption, arbitrary Byzantine behavior or all unbounded
executions. Evidence and remaining qualification are in [verification.md](verification.md).
