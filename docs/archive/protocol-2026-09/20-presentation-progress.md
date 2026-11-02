# 20 — Présentation des avancées Indexus

## Slide 1 — Le problème

Construire un stockage P2P où :

- la proximité géographique des données reste exploitable ;
- l'ownership est déterministe ;
- la charge se redistribue automatiquement ;
- les writes scalent horizontalement ;
- les reconfigurations restent petites et récupérables.

## Slide 2 — Une seule loi

\[
owner(z)=\arg\min_v id(z)\oplus id(v)
\]

Aucune exception quand une machine est pleine. On ajoute/déplace des sites ; on ne ment jamais sur l'owner.

## Slide 3 — IDs sémantiques

`zoneID = location || collection`, pas hash.

Conséquence : parent/enfant et voisinage GPS partagent les bits de poids fort, ce qui alimente :

- nearby search ;
- progressive loading ;
- agrégats hiérarchiques ;
- splits locaux significatifs.

## Slide 4 — Découpler vnodes et machines

Un vnode est un point logique. Une machine héberge plusieurs vnodes et porte les budgets : disque, writes, network.

Cela permet de conserver beaucoup de petits vnodes sans payer autant de machines.

## Slide 5 — W1 Stable Skeleton

Maintenir des cellules de préfixe suffisamment petites et toujours représentées.

Bénéfice : reconfiguration locale presque toujours ADD/REMOVE d'un seul vnode, donc très petite surface transactionnelle.

## Slide 6 — Hot scaling

```text
MOVE si problème de host
→ safe-spawn donor-only
→ multi-spawn
→ regional ADD-only
→ atom detection
```

La fragmentation temporaire est acceptée.

## Slide 7 — Handoff sûr

```text
snapshot → copy → mirror → freeze → READY → activation membership
```

Staging n'est jamais owner. Après commit, donor forwarde les routes stale.

## Slide 8 — Ballons d'essai

À froid : un scout régional explore une meilleure topologie + placement cible.

Les trials sont nombreux et bon marché ; les commits sont rares, revalidés, sous lease régional.

## Slide 9 — Placement physique intelligent

Le ballon et le MOVE planner coopèrent : choisir le survivor directement sur sa machine finale évite les doubles copies.

Simulation : ~0.58 M items copiés vs ~2.01 M pour compacte-puis-repack sur le workload testé.

## Slide 10 — Horizontal write scaling

Sans gros atome : débit ≈ `M×H` après stabilisation, si assez de granularité vnode.

Avec un atome `p_max` :

\[
\Lambda\le H/p_{max}
\]

Cette borne est observée dans les simulations.

## Slide 11 — P2P réel

- décisions MOVE à partir de local state + ResourceOffers DHT ;
- hot decisions limitées au donor/région ;
- balloons collectent explicitement leur région ;
- oracle global uniquement dans le simulateur pour mesurer l'écart.

## Slide 12 — Ce qui est nouveau dans la combinaison

Kademlia donne XOR ; Dynamo/Riak les vnodes/handoff ; P-Grid/Mercury les idées d'ordre/self-organization ; Cassandra les transitions de placement ; les travaux Berkeley le load balancing P2P.

Indexus assemble :

> **ID sémantique + ownership XOR déterministe + safe-spawn + W1 skeleton + balloons régionaux + placement machine indépendant.**

## Slide 13 — Ce qui reste à prouver

- coût réel par vnode ;
- recovery sous partitions ;
- RF/réplication ;
- MVCC multi-zone éventuel ;
- chaos tests de l'implémentation ;
- nearby/progressive search sur dataset réel.

## Slide 14 — Prochaine milestone

Implémenter les gates 0→5 : géométrie, accounting, handoff, activation batch, MOVE P2P — avant de rendre le rebalancer automatique.
