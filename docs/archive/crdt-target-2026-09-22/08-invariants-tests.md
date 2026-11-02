# 8. Invariants et tests

Les propriétés de safety tolèrent zéro mismatch.

## Géométrie

### ID-1

Zones et vnodes vivent dans le même espace 96 bits.

### OWN-1

\[
Owner(z,V)=argmin XOR
\]

Tests :

```text
TestOWN1_OwnerIsArgminXOR
fuzz vs independent slow oracle
small-space exhaustive
```

### ADD-1

Pour un vnode :

\[
E_{V+B}(v)\subseteq E_V(v)
\]

Test property sur espace réduit.

---

## Topologie CRDT

### CRDT-1 — merge laws

```text
TestCRDT_MergeCommutative
TestCRDT_MergeAssociative
TestCRDT_MergeIdempotent
```

### CRDT-2 — eventual convergence

Sous quiescence + eventual delivery :

```text
TestCRDT_DuplicateDelta
TestCRDT_ReverseDeliveryOrder
TestCRDT_PartitionHealConverges
TestCRDT_ConcurrentAddsConverge
```

Après convergence :

\[
Current(A)=Current(B)
\]

et tous les owners sont identiques.

### CRDT-3 — immutable Current

Un caller ne peut pas modifier l'état interne sans `Merge/ApplyLocalActivation`.

---

## Planning

### PLAN-1

`ValidatePlan` ignore les owners prédits et recalcule.

### PLAN-CRDT-1

Avant cutover :

\[
Changed_{now}\subseteq Changed_{base}
\]

pour un plan ADD-only.

Sinon abort/replan.

### HOT-1

Safe spawn donor-only.

### HOT-2

Safe split impossible => aucun side effect.

### REG-1

Regional ADD ne capture rien hors région.

---

## Autorité

### AUTH-1 — single head

Une zone possède au plus un head d'autorité valide.

### AUTH-2 — unique successor

Un même `Previous` ne peut produire qu'un seul certificat successor accepté.

```text
TestAUTH_ConcurrentSuccessorRejected
```

### AUTH-3 — only holder ACKs

\[
ACK(write,z,n)\Rightarrow n=AuthorityHolder(z)
\]

Tester même lorsque :

```text
TopologyOwner != AuthorityHolder
```

### AUTH-4 — restart durability

Après restart, un ancien holder ayant transféré ne redevient jamais autoritaire.

---

## Handoff

### HND-1

`PREPARED` et `CUTOVER_READY` ne donnent pas l'autorité.

### HND-2

Tout write ACKé survit.

### HND-4

Freeze partitionne complètement le log autour de `F`.

### MUT-1

\[
Snapshot=[1,S]
\]

\[
Mirror=(S,F]
\]

Couverture :

\[
[1,F]
\]

sans trou.

### MUT-2

Replay `(zone,seq)` idempotent.

### DAG-1

Changed child `PREPARED` avant prepare parent.

Parent n'attend pas child frozen.

### HIER-1

Materialize avant S / entre S et F / après F => snapshot / mirror / parked.

---

## Routing

### ROUTE-1

Une route stale ne donne jamais d'autorité stale.

### FWD-1

Residual jamais authoritative.

### FWD-2

Forwarding ne boucle pas ; dépassement => resync/error explicite, jamais résultat vide.

---

## Capacity

### CAP-1

\[
PhysicalLoad\le C
\]

avec writes normaux + staging + residual + reservations concurrents.

---

## MOVE

### MOVE-1

Même `VNodeID`, ownership logique inchangé.

### MOVE-2

Un vnode physique n'a qu'un host servant à un instant donné.

---

## GC

### GC-1

Pas de suppression residual avant :

```text
receiver durable through F
+ authority certificate durable
+ activation durable/reconstructible
+ donor FORWARD_ONLY durable
```

---

## Operational

### MIR-1

Si `rho >= 1` persiste, pas de freeze aveugle.

### AUTO-1

Décision correcte selon type de pression.

### AUTO-2

Time-to-exhaustion avec fake clock/EWMA.

---

## Model-check minimal

Explorer des interleavings de :

```text
AddTopologyOp
DeliverTopologyDelta
Partition
Heal
Write
PrepareSnapshot
Mirror
Materialize
Freeze
TransferAuthority
CrashDonor
CrashReceiver
Restart
Forward
GC
```

Après chaque step :

```text
OWN-1
CRDT-1/2 local consistency
AUTH-1/2/3
CAP-1
HND-2
HND-4
FWD-1
GC-1
```

---

## Discipline des tests

Une règle doit idéalement avoir :

1. un test court lisible ;
2. un property/fuzz seulement s'il élargit réellement l'espace ;
3. un LONG/modelcheck uniquement si une dimension supplémentaire est explorée.

`INDEXUS_LONG=1` n'ajoute aucune nouvelle règle.

Deux tests qui détectent la même classe de panne avec le même mécanisme sont candidats à fusion.
