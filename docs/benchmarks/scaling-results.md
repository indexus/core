# Débit d’écriture et scaling local — 22 septembre 2026

## Revalidation du défaut durable batché

Le défaut du runtime et de la commande est maintenant `durable-batch` : disque
synchronisé, lots de 256 au maximum, collecte de 2 ms. Le run isolé
`.local/benchmarks/durable-default-isolated` acquitte 5 000/5 000 insertions
optimistes à **2 747,6 ACK/s** (1,82 s), avec 128 workers et un seul writer, sans
erreur d’audit. Ce résultat durable ne se compare pas directement aux chiffres
logiques sans fsync ci-dessous.

La matrice `.local/benchmarks/durable-default-review` couvre optimistic, normal et
adversarial, chacun à 3 000 écritures sur 1/2/4 nœuds. Huit runs passent ; normal à
quatre nœuds dépasse le délai (2 738 ACK, 262 indisponibles), puis son replay à
25 % passe avec 3 000 ACK. Aucun audit ne signale de violation. Les débits de cette
matrice ont subi les tests disque exécutés en parallèle : ils qualifient les
issues et le replay, pas une capacité de scaling.

Le test `TestCausalAggregateRefreshAcrossChildrenAndRestart` vérifie les 201 du
handler HTTP, puis les comptes et sommes des parents et enfants depuis deux
nœuds après insertions, remplacement, suppression et redémarrage. Le runtime
causal dérive les agrégats frais à la lecture. Une passe ultérieure rétablit aussi
la reconstruction périodique des résumés parents via Update, avec publication
atomique et conservation des anciens totaux en cas d'échec. Les lectures
superficielles distantes redirigent au
lieu de servir le cache legacy sans borne de fraîcheur. Tests complets et vet
passent ; race passe sur cmd/node, cluster, mesh et benchmark.

## Pourquoi les premiers runs plafonnaient à 151 ACK/s

Le routage n’était pas la cause principale : toutes les requêtes mesurées allaient
directement au bon détenteur. Le chemin disque effectuait en revanche un commit
Bolt synchronisé par écriture. Il recalculait aussi la capacité après chaque
mutation en parcourant récursivement toutes les données, l’historique, les reçus
de déduplication et le staging. Ce second coût croissait avec le volume.

Deux contentions s’ajoutaient : le mutex d’un writer couvrait l’appel transport et
le commit entier, et l’observateur relisait tous les enregistrements à chaque
échantillon. Aucun cycle de verrous n’a été trouvé : le problème était la largeur
des sections critiques et des scans, pas un deadlock.

Le chemin courant utilise maintenant :

- le group commit Bolt pour les écritures concurrentes ;
- un compteur exact des octets encodés, mis à jour dans la même transaction que
  la donnée et reconstruit intégralement à l’ouverture ou après un handoff rare ;
- un mutex writer limité à la lecture/fusion de la topologie CRDT ;
- une lecture O(1) du compteur de capacité dans l’observateur.

Le compteur incrémental est comparé à un scan complet dans les tests après un lot
concurrent et après remplacement d’une ligne. La callback de batch remet aussi
son état de sortie à zéro, car Bolt peut la rejouer seule si une autre callback du
groupe échoue.

## Ablation stockage

Mac darwin/arm64, 8 CPU, un nœud, dataset optimiste, 5 000 insertions, 128 workers,
pas d’inventaire intermédiaire. Tous les runs ont zéro erreur d’audit.

| Mode | ACK/s | Temps de charge | Interprétation |
| --- | ---: | ---: | --- |
| `durable` | 102,5 | arrêt après 30 s, 3 227/5 000 ACK | un `fsync` par ACK domine |
| `durable-batch` | 3 231,2 | 1,55 s | ACK durable après le `fsync` commun |
| `logical` | 8 824,1 | 0,57 s | coût transactionnel sans synchronisation physique |
| `logical-batch` | 19 843,2 | 0,25 s | mesure locale du protocole hors disque |

Par rapport à la première ablation effectuée avant le compteur incrémental,
`logical-batch` passe de 1 414 à 19 843 ACK/s, `logical` de 330 à 8 824 et
`durable-batch` de 853 à 3 231. Les volumes diffèrent (2 000 puis 5 000), donc ces
ratios décrivent l’ordre de grandeur observé et ne sont pas un benchmark normatif.

Le mode logique conserve l’atomicité Bolt, l’autorité, les fences, les séquences,
l’historique et la déduplication. Il ne garantit pas qu’un ACK survive à une panne
machine avant vidage par le système. Le runtime du nœud reste durable par défaut.

## Concurrence d’un writer

Après réduction du mutex, 20 000 insertions en `logical-batch` donnent
12 555 ACK/s avec un writer partagé par 64 workers, contre 11 818 ACK/s avec
64 writers. Les deux runs passent l’audit et toutes les routes sont directes. Un
test force deux échanges simultanés sur le même writer et la suite ciblée passe
avec le détecteur de courses.

## Scaling 1 / 2 / 4 nœuds

Chaque point ci-dessous a trois répétitions (seeds 22, 23, 24), 10 000 insertions
par nœud, 32 workers et un writer par nœud, débit offert et volume multipliés par
le nombre de nœuds, `logical-batch`, aucun join pendant la charge. Les inventaires
intermédiaires sont désactivés ; l’audit final reste complet.

| Nœuds | ACK par run | ACK/s min | ACK/s médiane | ACK/s max | Efficacité médiane | Part max d’un nœud |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 10 000 | 7 961 | 8 645 | 8 706 | 100 % | 100 % |
| 2 | 20 000 | 15 978 | 16 471 | 16 875 | 95,3 % | 50,5 % max |
| 4 | 40 000 | 25 359 | 30 079 | 30 853 | 87,0 % | 25,3 % max |

Les neuf runs passent, sans refus, relais ni erreur d’audit. Le débit médian est
1,91× à deux nœuds et 3,48× à quatre. Ce résultat montre un scaling local proche
du linéaire pour une distribution équilibrée ; il ne remplace pas une mesure sur
machines et volumes physiques indépendants.

Avec un inventaire chaque seconde, une autre passe donne 8 481, 15 964 et
11 431 ACK/s. À quatre nœuds, une observation atteint 1,17 s : la lecture complète
des lignes devient le travail dominant et déforme la courbe. Le rapport expose
`observer_ms` précisément pour détecter ce cas.

Le profil normal antérieur reste une limite utile : 5 000 lignes sur quatre
nœuds se répartissaient 967 / 988 / 433 / 2 612. Une zone chaude atomique garde un
seul writer autoritaire ; ajouter des machines ne la découpe pas. Les splits
HotTrie ou plusieurs zones sont nécessaires pour scaler ce cas.

## Rapport avec l’historique

Les commits historiques `4ee39ee` et `ca51f2d` mesuraient plusieurs milliers à
plusieurs dizaines de milliers d’insertions par seconde avec le store mémoire.
Ils ne payaient pas la durabilité du nouveau cœur. `c668320` avait introduit les
lots `FEED_BATCH` et `FORWARD_BATCH`; `8040451` avait ensuite restauré les
protections de staging, freeze et ingress pair. `0db7b4b` avait déjà identifié le
coût d’une observation exhaustive.

Le WAL legacy contient toujours un group commit : les appels `SyncAppend`
concurrents partagent un flush et un `fsync`, avec une fenêtre minimale de 2 ms,
et chaque ACK attend que son ticket soit couvert. Le mode `durable-batch` transpose
ce principe à Bolt sans réintroduire le protocole legacy : transaction logique,
reçu de replay, historique, capacité et ACK appartiennent au même commit.

## Mesure du code et du travail retiré

Le scanner AST donne actuellement 22 101 LOC de production et 23 810 LOC de tests.
La version CRDT qualifiée avant le banc en comptait 20 673 et 23 182. La variation
est donc **+1 428 production / +628 tests** : cette phase ajoute un banc, des
rapports et une capacité de routage ; elle ne doit pas être présentée comme une
réduction de LOC. Le banc représente à lui seul 1 049 LOC de production et 156 de
tests. Les réductions neutres antérieures restent mesurées séparément dans
`docs/refactor-measurements.md`.

Sur le chemin d’un ACK causal, la mesure utile est le travail supprimé :

| Opération par ACK | Avant | Après |
| --- | ---: | ---: |
| parcours complet des données pour la capacité | 1, soit O(volume) | 0, mise à jour O(écriture) |
| décodage JSON de la vue quorum inutilisée | 1 | 0 |
| sérialisation JSON du reçu global et local | 2 | 1, octets réutilisés |
| mutex writer pendant transport + commit | 1 section longue | sections courtes autour de la CRDT |
| `fsync` en mode durable batché | 1 par ACK | 1 partagé par groupe |

La contrepartie est un compteur persistant supplémentaire et son test de
réconciliation. Cette complexité est explicite ; elle sert la garantie de capacité
au lieu de déplacer le scan hors transaction ou d’accepter un dépassement.

Artefacts locaux : `.local/benchmarks/storage-ablation-v4-*`,
`.local/benchmarks/writer-lock-v1-*`, `.local/benchmarks/scale-v1-*`,
`.local/benchmarks/scale-v2-*` et `.local/benchmarks/scale-v3-*`.

## Group commit sous charge ouverte — 2 novembre 2026

Les optimisations historiques (group commit du WAL, capacité incrémentale et mutex
writer limité à la topologie) ont été retrouvées. Le runtime causal les possédait
déjà sous une autre forme ; le problème restant était le calendrier des lots.
Dans bbolt 1.4.1, un timer peut détacher un petit lot avant que ce lot ait acquis
le writer. Pendant un commit lent, plusieurs petits lots se retrouvent donc
à attendre chacun leur propre commit synchronisé.

`internal/cluster/write_batch.go` maintient un seul group commit en vol par store.
Les arrivées pendant ce commit s'accumulent pour le suivant. Les lots restent
bornés ; un groupe partiel conserve la fenêtre de collecte configurée. Le défaut
reste 256 callbacks et 2 ms. Aucun ACK anticipé ni NoSync n'est introduit. Un
conflit de reçu sans mutation ne fait plus annuler les callbacks voisins. Les
erreurs après mutation conservent rollback et rejeu isolé. La fermeture termine
les soumissions acceptées avant de fermer Bolt.

Comparaison fraîche avant/après, même configuration, 12 000 lignes dans 1 024
zones, 16 collections, débit présenté 300/600/900 par seconde, 96 workers,
12 writers, compteurs actifs, disque synchronisé et collecte de 2 ms :

| Mesure | Avant | Après |
| --- | ---: | ---: |
| ACK | 12 000 | 12 000 |
| Temps d'insertion | 82,96 s | 24,47 s |
| p95 depuis l'heure prévue, file incluse | 56,16 s | 283 ms |
| p95 de traitement, retries inclus | 1 412 ms | 155 ms |
| Pic de file échantillonné | 8 985 | 237 |
| Vnodes finaux | 5 | 5 |
| Écarts parmi 16 014 préfixes audités | 0 | 0 |

Le pic de file du run final est fourni exactement dans le rapport JSON ; les
pointes entre échantillons ne sont pas mesurées. Cette comparaison comporte un
seul run par variante, sur le même SSD partagé. Les microbenchmarks disque en
boucle fermée restent proches de 2 000 insertions/s avant et après : le gain
concerne surtout la formation des files sous arrivées ouvertes et les commits
concurrents, pas un facteur uniforme sur toute écriture isolée.

Le rejeu final de 60 000 lignes à 150/300/450 par seconde acquitte toutes les
lignes en 244,49 s : p95 total 70,4 ms, p95 de traitement 68,8 ms, pic de file 84,
2 → 8 vnodes sur 4 machines simulées. Les 16 014 préfixes sont exacts, tous les
handoffs sont acquis et les agrégats convergent en 0,66 s après les écritures.
La réouverture des huit disques retrouve exactement les 60 000 payloads, sans
doublon autoritaire ni divergence ; somme entière de la métrique 0 : 1 799 970 000.

Le précédent 60k qualifié avait un p95 de 35,39 s et un pic de file de 11 161.
Cette comparaison est historique : le code a évolué, le nombre final de vnodes
passe de 7 à 8 et les cadences d'observation/progression diffèrent (1 s / 10 s
contre 0,5 s / 15 s). Elle complète la comparaison fraîche à 12k sans constituer
une mesure statistique de capacité maximale ni un scale physique multi-hôtes.

Artefacts locaux : `outputs/indexus-write-performance-2026-11-02` dans le workspace
Cockpit : rapports complets, profils CPU, snapshots du chemin disque avant
correction, manifeste SHA-256, audit de réouverture et logs des tests.
