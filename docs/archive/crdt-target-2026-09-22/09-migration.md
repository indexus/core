# 9. Migration depuis le topology quorum

L'objectif est de remplacer la coordination globale de topologie sans réécrire le reste du kernel.

## Étape 0 — geler les invariants existants

Conserver verts :

```text
OWN-1
PLAN-1
HOT-1
REG-1
CAP-1
MOVE-1
HND-2
HND-4
DAG-1
HIER-1
FWD-1
NODE-OWN-1
READ-1
```

Le changement de topology backend ne doit pas modifier XOR.

---

## Étape 1 — introduire l'interface Replica

Créer :

```go
type TopologyReplica interface {
    Current() View
    Frontier() Frontier
    Digest() Digest
    Merge(TopologyDelta) error
    DeltaSince(Frontier) TopologyDelta
    Publish(ActivationOp) error
}
```

Garder temporairement l'ancien backend derrière un adapter si nécessaire.

---

## Étape 2 — ajouter `authority.go`

Ne pas essayer de faire porter la single-writer safety au topology CRDT.

Introduire :

```text
AuthorityHead
TransferCertificate
CurrentAuthority
Transfer
```

Faire passer writes et authoritative reads par cette couche.

---

## Étape 3 — CRDT ADD-only local

Implémenter :

```text
ActivationOp set
union merge
frontier
immutable Current
```

Tests des lois CRDT avant tout réseau.

---

## Étape 4 — anti-entropy

Ajouter :

```text
frontier exchange
delta exchange
full-state fallback
```

Tester duplication, reorder, partition/heal.

---

## Étape 5 — handoff -> authority transfer -> topology publish

Nouvel ordre :

```text
prepare
freeze
authority certificate
receiver durable ACK
publish ActivationOp
forward-only donor
GC later
```

Le topology publish ne donne pas lui-même le droit d'ACK.

---

## Étape 6 — plans stale

Ajouter `BaseFrontier`.

Avant cutover :

```text
current diff
subset check
current authority re-resolution
```

Un authority head changé => rebase.

---

## Étape 7 — modelcheck vues divergentes

Ne plus supposer :

```text
all nodes share same View
```

Tester :

```text
A knows V
B knows V+J
C knows V+J+K
```

tout en exigeant :

```text
single authority
acked writes survive
eventual topology convergence
```

---

## Étape 8 — supprimer le quorum topology

Seulement lorsque :

```text
CRDT-1
CRDT-2
AUTH-1
AUTH-2
AUTH-3
AUTH-4
ROUTE-1
HND-2
GC-1
```

sont verts sous partition/restart/reorder.

Le quorum n'est alors plus nécessaire pour la topology.

---

## Non-objectifs de cette migration

Ne pas ajouter en même temps :

- data replication ;
- automatic failover after permanent holder loss ;
- W1 retirement ;
- balloons ;
- multi-writer CRDT payload ;
- global snapshots.

Chaque sujet possède un modèle de correctness différent.
