# Compteurs dérivés sous charge — machines simulées, 22 septembre 2026

Banc `tools/benchmark -summaries` : chemin complet `indexus.Node`, vnodes
répartis sur des machines simulées, latence de 2 ms injectée sur chaque saut
inter-machine (clients compris), job `Update` toutes les secondes, join d’un
vnode à 50 % de la charge, stockage `logical-batch` sauf mention contraire.
Mac darwin/arm64, 8 CPU, un seul disque partagé par toutes les bases Bolt.
Chaque préfixe de l’arbre dérivé est comparé aux enregistrements durables lus
sur tous les détenteurs après convergence de la racine.

Les chiffres remplacent ceux d’une première passe dont le harnais affamait sa
propre boucle d’ACK (voir plus bas) ; ces premiers chiffres ne sont pas repris.

## Ce que la campagne a trouvé et corrigé

| Défaut | Symptôme au banc | Correction |
| --- | --- | --- |
| Rescan de la zone à chaque write | O(lignes) par insertion sur une zone chaude | `ApplyRecord` renvoie l’enregistrement remplacé ; delta exact |
| Republication de toute la map de résumés à chaque write | O(zones) par insertion | `GetAggregates` lit la zone sous mutex ; plus de map atomique |
| État causal redécodé en JSON par write, par push et par connaissance reçue | 30–40 % du CPU dans `readCausal` | `CausalRouting()` expose le snapshot déjà mis en cache par le store |
| Delta appliqué à chaque passage de la réponse par le nœud applicateur | zone chaude comptée jusqu’à 10 fois pendant un join | seul l’appel qui a routé localement plie le delta ; relais borné à 64 sauts |
| Fold et delta concurrents | feuille à 19 pour 9 lignes sous `-race` | réconciliation par séquences de zone (`folded` / `applied`) |
| Données arrivées par handoff invisibles jusqu’au tick suivant | nouveau owner répond 0 jusqu’à 10 s | fold déclenché par l’install et par la maintenance ; fold sur l’inventaire writable, pas sur l’inventaire causal bloquant |
| Nouveau holder rejeté par la révision de l’ancien | contribution du nouveau owner ignorée | un holder différent, vérifié owner courant, remplace sans condition de révision |

Deux défauts du banc lui-même : l’observation (inventaire complet) partageait
un `select` équiprobable avec la comptabilité des ACK et gelait le débit mesuré
dès qu’elle dépassait l’intervalle ; elle tourne maintenant dans sa goroutine.
Un run dont la maintenance finale n’a pas abouti dans le budget de drain est
classé `inconclusive` : tant que `Rebalance` n’a pas transféré une région,
l’ancienne autorité la détient alors que la vue XOR nomme déjà le nouveau
owner, et l’oracle comparerait deux définitions d’owner.

## Surcoût des compteurs sur le chemin d’écriture

Une machine, pas de join, 20 000 insertions, débit offert 4 000 puis 8 000 op/s
par vnode, 32 workers et 1 writer par vnode, deux répétitions appariées.

| VNodes | Service nu ACK/s | Node + compteurs ACK/s | p95 service nu / compteurs |
| ---: | ---: | ---: | ---: |
| 1 | 5 145 · 5 209 | 5 096 · 5 103 | 5,9 / 6,3 ms |
| 2 | 9 132 · 9 094 | 8 927 · 8 896 | 6,7 / 8,1 ms |
| 4 | 16 644 · 16 629 | 15 802 · 11 636 | 10,6 / 13,5 ms |

Le fold same-vnode coûte 1 à 2 % ; deux et quatre vnodes ajoutent les pushes
inter-vnodes (1 750 à 2 300 contributions pour 20 000 lignes). À quatre vnodes
et 16 000–32 000 op/s offerts, trois répétitions supplémentaires donnent
15 523 / 11 240 / 9 670 ACK/s pour le service nu et 15 816 / 12 492 / 15 955
avec compteurs sans tick, 14 538 / 15 525 / 15 932 avec tick : la variance de la
machine dépasse l’écart entre les deux modes. Le 11 636 ci-dessus est un de ces
runs bruités, pas un plateau.

## Machines simulées, latence 2 ms, join à 50 %

10 000 insertions, 2 000 puis 4 000 op/s offerts, 64 workers, 4 writers.
`Converg.` est le délai entre la dernière écriture et l’égalité de toutes les
racines `@` avec les lignes autoritaires. `Préfixes` compte les clés vérifiées
par l’oracle ; zéro écart partout.

| Machines × vnodes | Profil | ACK/s | p95 total | p95 service | Converg. | Préfixes | Push / get / inventaires |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| 1 × 2 | optimistic | 2 645 | 46 ms | 8,5 ms | 2,25 s | 50 231 | 4 419 / 151 / 0 |
| 1 × 2 | normal | 2 579 | 118 ms | 9,0 ms | 2,71 s | 42 149 | 3 128 / 147 / 0 |
| 1 × 2 | adversarial | 1 717 | 214 ms | 11,9 ms | 0,16 s | 4 953 | 186 / 32 / 0 |
| 2 × 2 | optimistic | 2 663 | 24 ms | 8,6 ms | 1,30 s | 50 231 | 5 258 / 353 / 0 |
| 2 × 2 | normal | 2 627 | 51 ms | 10,0 ms | 2,32 s | 42 149 | 3 900 / 409 / 0 |
| 2 × 2 | adversarial | 1 595 | 2 952 ms | 9,6 ms | 0,26 s | 4 953 | 130 / 108 / 0 |
| 4 × 2 | optimistic | 2 101 | 790 ms | 53,9 ms | 2,27 s | 50 231 | 5 881 / 754 / 0 |
| 4 × 2 | normal | 2 236 | 477 ms | 49,4 ms | 0,77 s | 42 149 | 3 841 / 656 / 0 |
| 4 × 2 | adversarial | 2 611 | 94 ms | 27,3 ms | 0,45 s | 4 953 | 128 / 213 / 0 |
| 2 × 2, service nu | optimistic | 2 663 | 25 ms | 10,9 ms | — | — | — |
| 2 × 2, service nu | normal | 2 664 | 36 ms | 7,6 ms | — | — | — |
| 2 × 2, service nu | adversarial | 1 028 | 6 410 ms | 10,1 ms | — | — | — |

Neuf vnodes sur huit cœurs (4 × 2 plus le join) saturent le portable : le p95
de service y monte à 50 ms pour les deux modes, ce n’est pas un coût des
compteurs. Le banc n’émet aucun RPC `inventory` : la réconciliation lit
l’inventaire local et interroge les enfants connus ou les détenteurs distants
pour les zones dont il est le parent. Le trafic de résumés reste de l’ordre
d’un push pour deux à trois lignes sur ces profils diffus, et de quelques
dizaines de pushes pour le profil `adversarial` où une zone concentre les
écritures : le coalescing fait son travail là où il compte.

Pendant la charge, la racine accuse un retard médian de quelques centaines de
lignes à 2 000–4 000 op/s : c’est la fenêtre d’une seconde par arête
enfant→parent, voulue pour borner le trafic à 64 appels/s par parent et par
collection. Après la dernière écriture, la racine rattrape en une fenêtre.

Le p95 total du profil `adversarial` — et les latences de plusieurs secondes
autour du join dans les autres profils — viennent d’un stall préexistant du
handoff : les 64 écritures en vol au moment du join restent bloquées 5 à 6 s
sans erreur ni retentative, avec ou sans compteurs (service nu : 5,7 s).
La transaction de handoff tient le verrou d’écriture Bolt du détenteur. Ce
constat appartient au chantier handoff, pas aux compteurs.

## Stockage durable

`durable-batch`, 2 machines × 2 vnodes, 3 000 insertions à 300 puis 600 op/s.
Résultats dans `counters-final-durable-m2` et `counters-final-bare-durable-m2`.
Cinq bases Bolt synchronisées sur un seul SSD portable plafonnent à 150 ACK/s
avec compteurs et 189 sans, p95 de service autour d’une seconde dans les deux
cas (`fsync` sérialisés) ; les compteurs convergent en 0,26 s après la dernière
écriture, 15 912 préfixes sans écart. Ce plafond est celui du disque de test, déjà constaté à quatre nœuds
dans [scaling-results.md](scaling-results.md).

## Limites

Transport en mémoire avec latence injectée, pas HTTP ; toutes les instances
partagent CPU et disque ; les débits sont ceux d’un portable et varient de 30 %
d’un run à l’autre à forte charge. Le mode « même machine, autre vnode » reste
classé distant (pas de MachineID). L’oracle vérifie compte et sommes float64 à
tolérance relative 1e-6 ; il ne teste ni suppressions massives, ni redémarrage
pendant la charge, ni partition longue.

Artefacts : `.local/benchmarks/counters-final-*`, `paired-*`, `n4-*`,
`counters-overhead-bare` (bases Bolt supprimées après rapport).
