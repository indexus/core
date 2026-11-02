# 12 — Plan de validation par étapes

Le principe : **ne pas implémenter l'étape suivante tant que les invariants de la précédente ne sont pas automatisés**.

## Gate 0 — Encodeur et géométrie

Implémenter :

- encode/decode 96 bits ;
- `zoneKeyID` ;
- XOR distance ;
- owner static.

Tests obligatoires :

- round-trip BASE64 ;
- parent/enfant partagent `6p` bits ;
- same GPS / different collection ;
- owner déterministe ;
- ID vnode dupliqué refusé.

**Exit criteria :** property tests ≥ millions de cas sans divergence encodeur/oracle.

## Gate 1 — Query hierarchy

Implémenter : child markers, parent aggregate reads, progressive traversal.

Valider :

- parent/child peuvent avoir owners différents ;
- traversal trouve tous les enfants ;
- topology generation pinned par requête ;
- nearby ordering par préfixes.

## Gate 2 — Machine accounting

Implémenter : `Owned/Residual/Staging/ReservedIncoming`.

Valider :

- admission concurrente ;
- reservations atomiques ;
- aucun overshoot C ;
- crash/libération des reservations.

## Gate 3 — MOVE host sans changement XOR

Valider :

- ownership identique avant/après ;
- read/write pendant move ;
- donor forwarding ;
- placement P2P via ResourceOffers.

## Gate 4 — Handoff zone

Implémenter snapshot/copy/mirror/freeze/READY.

Valider :

- toutes les races apply/snapshot ;
- `ρ` divergence ;
- crash à chaque phase ;
- parent MATERIALIZE ;
- read linearizability zone.

## Gate 5 — Activation component

Implémenter vnode/batch activation fenced.

Valider :

- nouveau vnode capturant plusieurs zones ;
- aucune zone active avant staging prêt ;
- batch virtuel `D→J6→J8`, copy physique direct ;
- stale clients forwardés.

## Gate 6 — Safe HotPlanner

Valider :

- external steal = 0 donor-only ;
- multi-hotspot ;
- safe-atoms ;
- regional fallback ;
- atom absolu.

## Gate 7 — W1 skeleton

Valider :

- split avant saturation ;
- cold merge avec hystérésis ;
- workers leases ;
- `V=O(M)` ;
- taille de handoff bornée.

## Gate 8 — P2P placement

Valider sans oracle global :

- ResourceOffers ;
- directory staleness ;
- reservations concurrentes ;
- bundle multi-resource ;
- drain machine.

## Gate 9 — Balloons régionaux

Valider :

- summary tree ;
- scout déterministe ;
- nested/disjoint leases ;
- memberDigest ;
- hot preemption ;
- placement cible conjoint.

## Gate 10 — End-to-end dynamic

Scénarios optimistic/normal/pessimistic/adversarial avec :

- croissance dataset ;
- write ramp ;
- machine scale-out/in ;
- vnode scale-out/in ;
- network contention ;
- failures.

**Exit criteria :** invariants safety zéro violation ; métriques perf comparées aux oracles.

## Gate 11 — Chaos production-like

Injecter partitions réseau, process kill, disk slow, packet loss, host replacement, clock skew, reconnects, clients stale.

Ne mesurer les performances réelles qu'après avoir stabilisé cette phase de safety.
