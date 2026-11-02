# Indexus — protocole CRDT cible

Cette documentation remplace le modèle « topologie committée par quorum » par un modèle plus P2P :

\[
\boxed{
\text{géométrie XOR déterministe}
+
\text{topologie monotone convergente}
+
\text{transferts causaux d'autorité}
}
\]

La règle d'ownership logique reste inchangée :

\[
Owner(z,V)=\arg\min_{v\in V} \bigl(ID(z)\oplus ID(v)\bigr)
\]

mais `V` est désormais une **vue locale convergente**, pas une génération globale obtenue par consensus.

La safety des écritures ne dépend donc plus du fait que tout le monde connaisse immédiatement la même topologie. Elle dépend d'une seconde propriété :

> Une vue périmée peut router vers le mauvais endroit, mais elle ne doit jamais permettre au mauvais endroit d'ACK une mutation.

## Documents

1. [01-model.md](01-model.md) — modèle global, hypothèses et garanties.
2. [02-math.md](02-math.md) — ID 96 bits, XOR, monotonie des ADD, bornes.
3. [03-topology-crdt.md](03-topology-crdt.md) — CRDT de topologie, merge, anti-entropy, activations concurrentes.
4. [04-authority-handoff.md](04-authority-handoff.md) — chaîne d'autorité, snapshot/mirror/freeze, recovery, forwarding.
5. [05-scaling.md](05-scaling.md) — MOVE, HotTrie, Regional ADD, autoscale et choix des machines.
6. [06-bounds.md](06-bounds.md) — bornes de capacité, débit, convergence et limites explicites.
7. [07-modules.md](07-modules.md) — modules Go et responsabilités.
8. [08-invariants-tests.md](08-invariants-tests.md) — invariants normatifs et stratégie de vérification.
9. [09-migration.md](09-migration.md) — migration depuis le store topology quorum/CAS.
10. [10-retire-future.md](10-retire-future.md) — REMOVE, W1 et balloons : pourquoi ils restent séparés.

## Statut

Ce document décrit le **modèle cible CRDT**. Les éléments qui existent déjà dans le code (XOR, `ValidatePlan`, handoff, capacity, HotTrie, Regional ADD, MOVE) doivent être conservés autant que possible. Les changements principaux concernent :

- le store de topologie ;
- la notion d'autorité d'écriture ;
- la revalidation des plans sous topologie concurrente ;
- l'anti-entropy ;
- le model-check avec vues divergentes.

W1 et les balloons restent hors du chemin actif tant qu'un protocole de retrait sûr n'est pas implémenté.
