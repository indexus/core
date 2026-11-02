# 04 — Spécification normative du protocole

Les mots **MUST**, **SHOULD**, **MAY** expriment la force de la règle.

## 1. Objets

### Zone

```text
Zone {
  collection
  location
  id96
  item_count
  byte_count
  write_fast
  write_slow
  read_fast
  read_slow
  seq
}
```

### Vnode

```text
VNode {
  id96
  name_base64_16
  state
  host
  owned_zones
  skeleton_cell
  topology_generation
}
```

### Machine

```text
Machine {
  id
  owned
  residual
  staging
  reserved_incoming
  write_load
  mirror_load
  copy_network
  hosted_vnodes
}
```

### Skeleton cell

```text
CellSummary {
  prefix
  member_count
  member_digest
  items
  bytes
  write_slow
  read_slow
  growth
  generation
}
```

## 2. Invariants d'ownership

**O1.** `owner(z)` MUST être nearest XOR parmi `V_active`.

**O2.** Un vnode shadow MUST NOT participer à `owner()`.

**O3.** Un donor retired MUST NOT servir une copie locale comme authoritative read.

**O4.** Une activation MUST être fenced par une génération / intent monotone.

## 3. Invariants de capacité

**C1.** Une machine MUST garantir :

\[
Owned+Residual+Staging+ReservedIncoming\le C
\]

**C2.** Une réservation incoming MUST être persistée avant de démarrer une copie.

**C3.** À mesure que les bytes réservés deviennent staging, la réservation correspondante décroît afin d'éviter un double comptage.

**C4.** Un insert qui ne peut pas réserver sa capacité MUST NOT être ACKé avant scale/move.

## 4. États vnode

```text
SHADOW
ACTIVE_ANCHOR
ACTIVE_WORKER
HANDOFF_SOURCE
READY
DRAINING
FORWARD_ONLY
RETIRED
```

Un même vnode peut être anchor ou worker selon sa fonction actuelle ; cela n'a aucune incidence sur XOR.

## 5. États cellule

```text
STABLE
HOT_EXPAND
REFINING
COMPACTING
COARSENING
RECOVERING
```

Priorité :

```text
RECOVERY > HOT > REFINE > committed handoff > MOVE > cold compaction > merge > trial
```

## 6. Mutations de topologie autorisées

### ADD vnode

- MUST vérifier ID unique.
- MUST simuler l'owner delta.
- En hot donor-only, SHOULD prouver `newOwner=J ⇒ oldOwner=D`.
- MUST préparer toutes les zones capturées avant activation.

### REMOVE vnode

- MUST simuler les destinations XOR restantes.
- MUST réserver staging sur les recipients.
- MUST préparer/catch-up avant retrait du membership actif.
- Le dernier vnode d'une skeleton cell protégée SHOULD NOT être retiré hors transition explicite de skeleton.

### MOVE host

- ID logique inchangé.
- Ownership XOR inchangé.
- Handoff physique obligatoire avant changement de host autoritaire.

### Skeleton split

- Créer au moins un site du côté enfant actuellement vide avant de considérer les deux enfants comme cellules indépendantes.
- SHOULD anticiper la croissance avant `S` hard.

### Skeleton merge

- Seulement après stabilité/cooldown.
- La cellule parent MUST rester non vide pendant toute la transition.

## 7. Générations

Les générations SHOULD être régionales plutôt que globales lorsque les régions sont disjointes.

Un proposal régional contient :

```text
region_prefix
member_digest
aggregate_watermark
intent_id
target_membership
barrier_vector
```

Un commit MUST revalider `member_digest` immédiatement avant l'intent durable.

## 8. P2P strict

Une action du protocole MUST pouvoir lister la provenance des informations utilisées :

```text
local machine state
local vnode state
regional summaries fetched explicitly
resource offers discovered via DHT
regional participant ACKs
```

Une décision qui utilise un état « oracle/global » doit échouer en mode de simulation P2P-strict.
