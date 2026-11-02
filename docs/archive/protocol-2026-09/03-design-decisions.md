# 03 — Journal des décisions de conception

## D1 — L'owner XOR n'a jamais d'exception

**Décision.** `owner = argmin XOR(V_active)` pour toutes les opérations.

**Pourquoi.** Cela rend l'ownership déterministe, reconstruisible, testable et indépendant des états physiques temporaires.

**Rejeté.** `cannot take more`, second-nearest lorsque C est pleine, `ServePrefix`, tables d'override permanentes.

## D2 — `C` est une capacité machine, pas vnode

Plusieurs vnodes peuvent partager une machine. La machine compte :

\[
Owned+Residual+Staging+ReservedIncoming
\]

avant admission.

**Pourquoi.** Un vnode est une unité logique de tessellation/placement ; une machine est une unité de coût et de capacité.

## D3 — Beaucoup de vnodes sont acceptables

**Décision.** Optimiser d'abord machines/CPU/disque/network, pas `|V|`.

**Pourquoi.** Les simulations montrent qu'une granularité fine :

- améliore write balancing ;
- réduit blast radius et taille des handoffs ;
- facilite W1 ;
- permet le packing multi-ressources.

La vraie question est donc le coût runtime par vnode, à benchmarker explicitement.

## D4 — W1 Stable Skeleton

**Décision.** Maintenir des cellules de préfixe avec du headroom et au moins un vnode actif.

**Pourquoi.** À charge de cellule ≤ S, presque toute reconfiguration interne peut être réalisée par ADD/REMOVE unitaires sans violer le hard cap de taille.

**Important.** Le skeleton n'est pas une table d'ownership ; il est un invariant de reconfigurabilité.

## D5 — Hot path ADD-only

Sous pression topologique, ajouter des points est plus sûr que supprimer/remplacer : la portée peut être prouvée localement.

**Pourquoi.** Safe-spawn donor-only garantit `externalSteal=0`. Si cette granularité est insuffisante, on élargit à un sous-arbre fermé mais reste ADD-only.

## D6 — Cold path spéculatif

À froid, on accepte des « vols » internes à une région fermée afin de simplifier fortement la géométrie.

**Pourquoi.** Conserver seulement l'histoire des safe-splits laisse des minima locaux et des vnodes inutiles.

**Mécanisme.** Ballons d'essai : calcul sans autorité, target + placement cible + coût de transition.

## D7 — Ballon + placement physique conjoint

**Décision.** Un ballon propose aussi les machines cibles des survivors/anchors.

**Pourquoi.** « compacte puis repack » recopie les mêmes données plusieurs fois. Les simulations ont observé ~3.5× moins de copie en médiane avec un plan conjoint sur le workload testé.

## D8 — Data movement incrémental, activation logique groupée si nécessaire

Une zone peut snapshot/copy/mirror indépendamment, mais un nouveau vnode ne devient actif que lorsque toutes les zones que sa présence fera changer d'owner sont prêtes.

**Pourquoi.** Dès que `J ∈ V_active`, toutes les zones où `J` est nearest XOR changent immédiatement d'owner ; un commit zone-par-zone créerait une deuxième loi d'ownership.

## D9 — Staging compte dans la capacité

**Décision.** `Staging + ReservedIncoming` font partie du budget de machine.

**Pourquoi.** Sans réservation durable, des copies concurrentes dépassent C même si chaque handoff semblait admissible isolément.

## D10 — Donor forwarding après cutover

Après commit, un donor residual n'est plus une read replica autoritaire. Il devient `FORWARD_ONLY` et redirige les requêtes stale vers la génération courante.

**Pourquoi.** Évite qu'une vieille route devienne une vieille lecture ; modèle analogue au forwarding de vnodes dans Riak Core.

## D11 — Vue P2P, oracle global seulement pour mesurer

Les décisions réelles n'ont pas accès à `allMachines/allVnodes` global.

- MOVE : état local + quelques `ResourceOffer` récupérés via la DHT.
- Hot split : état donor / cellule.
- Balloon : état exact de la région collecté à la demande.
- Commit : lease/digest régional.

Le simulateur peut calculer un optimum global **après coup** pour quantifier l'écart.
