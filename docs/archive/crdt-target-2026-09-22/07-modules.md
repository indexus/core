# 7. Modules

La structure doit rester lean : le kernel contient les règles ; `indexus` orchestre ; les adapters font l'I/O.

## `internal/protocol/id.go`

Responsabilité :

- `ID [12]byte`;
- `ZoneID`;
- XOR ;
- LCP ;
- prefix ;
- guard ;
- fork.

Ne connaît jamais :

- Node ;
- réseau ;
- machine ;
- capacité.

---

## `internal/protocol/topology.go`

Responsabilité cible :

```go
type TopologyReplica struct { ... }

func (r *TopologyReplica) Current() View
func (r *TopologyReplica) Merge(delta TopologyDelta) error
func (r *TopologyReplica) Frontier() Frontier
func (r *TopologyReplica) DeltaSince(f Frontier) TopologyDelta
func (r *TopologyReplica) Digest() Digest
```

`Current()` retourne une vue immutable.

Le distributed CAS/quorum n'est plus la source d'autorité.

---

## `internal/protocol/authority.go`

Nouveau module recommandé.

Responsabilité :

- `AuthorityHead`;
- `TransferCertificate`;
- validation du predecessor ;
- unique successor ;
- résolution du holder courant ;
- recovery durable ;
- merge/observation des certificats.

Il ne connaît pas le transport HTTP.

---

## `internal/protocol/capacity.go`

Responsabilité :

\[
Owned+Residual+Staging+ReservedIncoming\le C
\]

- reservations ;
- promotion reservation -> staging ;
- staging -> owned ;
- owned -> residual ;
- GC release ;
- `ResourceOffer`.

Aucune géométrie XOR.

---

## `internal/protocol/plan.go`

Responsabilité :

- `TopologyPlan`;
- `ValidatedPlan`;
- `BaseFrontier`;
- recomputation complète avec `Owner`;
- revalidation juste avant cutover.

Un planner ne produit jamais l'autorité.

---

## `internal/protocol/hottrie.go`

Produit uniquement des ADD candidats donor-only.

Ne touche ni topology replica ni handoff.

---

## `internal/protocol/regional.go`

Produit uniquement des ADD contenus dans une région fermée.

---

## `internal/protocol/autoscale.go`

Décision :

```text
MOVE / HotTrie / Regional / Atomic / Noop
```

Ne provisionne rien.

---

## `internal/protocol/handoff.go`

Responsabilité :

```text
PREPARE
COPY
MIRROR
PREPARED
FREEZE
CUTOVER_READY
TRANSFER AUTHORITY
```

Le passage vers l'autorité doit utiliser `authority.go`.

---

## `internal/protocol/handoff_dag.go`

Responsabilité :

- child -> parent ;
- components ;
- dépendances de préparation ;
- regroupement des zones couplées.

Ne publie pas directement la topology.

---

## `internal/protocol/forwarding.go`

Responsabilité :

- `FORWARD_ONLY`;
- progression vers un holder/topology plus récent ;
- loop detection ;
- hints ;
- piggyback de deltas/certificats.

Residual interdit comme read source.

---

## `internal/protocol/placement.go`

Responsabilité logique recommandée :

- mapping `VNodeID -> MachineID`;
- MOVE host ;
- holder unique du vnode physique.

Ce mapping est distinct du topology CRDT.

---

## `indexus/`

Responsabilité :

- `Node`;
- read/write orchestration ;
- membership transport ;
- anti-entropy ticks ;
- storage wiring ;
- autoscale wiring ;
- spawn/MOVE execution.

Un write suit conceptuellement :

```text
ZoneID
-> local topology Owner hint
-> resolve AuthorityHolder
-> local apply OR forward
```

Le Node ne redéfinit ni XOR ni authority-chain validation.

---

## `internal/modelcheck/`

Doit maintenant modéliser plusieurs vues simultanées :

```text
V_A != V_B
```

Actions :

- topology delta delayed/duplicated/reordered ;
- partition/heal ;
- concurrent ADD ;
- prepare/freeze ;
- authority transfer ;
- crash/restart ;
- stale forwarding ;
- GC.

---

## `internal/simulation/`

Mesure :

- throughput ;
- time-to-relief ;
- bytes copied ;
- vnode growth ;
- machines ;
- residual ;
- anti-entropy lag.

N'est pas une preuve de safety.
