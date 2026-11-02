# 17 — Plan d'implémentation recommandé

## Milestone 1 — Pure geometry library

Livrer une librairie sans réseau :

- `ZoneKeyID(collection, location)` ;
- XOR distance / compare ;
- static owner ;
- Patricia utilities / LCP ;
- prefix summaries ;
- safe-spawn validator.

Ajouter property-based tests et fuzz.

## Milestone 2 — Read hierarchy / progressive loading

- child markers ;
- parent aggregates ;
- owner lookup per child ;
- generation pinning pour traversal ;
- nearby search prototype.

Benchmark fan-out / pruning.

## Milestone 3 — Physical accounting

- `Owned`, `Residual`, `Staging`, `ReservedIncoming` ;
- reservation transaction ;
- admission d'insert ;
- quotas disk/write/network.

Aucun scale automatique avant que ces compteurs soient fiables.

## Milestone 4 — Handoff state machine

Implémenter indépendamment du rebalancer :

```text
SNAPSHOT → COPY → MIRROR → CONVERGED → FROZEN → READY
```

Puis activation fenced séparée.

Chaos tests avant utilisation pour MOVE.

## Milestone 5 — MOVE host P2P

- ResourceOffer publishing ;
- directory lookup ;
- target reservation ;
- MOVE ID inchangé ;
- FORWARD_ONLY ;
- cold drain simple.

Comparer à oracle global dans simulateur uniquement.

## Milestone 6 — Hot safe-spawn

- `g(D)` local/régional ;
- HotTrie ;
- multi-spawn ;
- activation components ;
- atom detection.

Commencer par un seul donor ; seulement après, fallback Regional ADD-only.

## Milestone 7 — W1 skeleton

- cell summaries ;
- projected split ;
- merge hystérésis ;
- worker/anchor roles ;
- leases workers.

Mesurer coût réel par vnode avant de choisir `S/C` définitif.

## Milestone 8 — Balloon trials

- distributed summaries ;
- exact regional census ;
- scout election ;
- member digest ;
- proposal scoring ;
- aucune mutation au début.

D'abord utiliser les ballons uniquement pour recommander des suppressions, avec opérateur/debug output.

## Milestone 9 — Regional leases et auto-compaction

- lease witnesses ;
- parent/child conflict ;
- hot preemption ;
- placement target ;
- workers→anchors→drain→merge.

## Milestone 10 — End-to-end autoscaling

- write ramp ;
- machine provision/deprovision ;
- hot-spawn + MOVE combinés ;
- slow/cold stabilization ;
- cross-resource pressure.

## Milestone 11 — Production hardening

- persistent topology intents ;
- recovery matrix ;
- admin tooling ;
- traces/debug visualizer ;
- invariant watchdog ;
- canary scale operations ;
- rate limits / kill switches.
