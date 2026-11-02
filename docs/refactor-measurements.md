# Mesures du refactor avant la transition CRDT — 22 septembre 2026

Périmètre : sources Go de production et tests, hors dépendances et artefacts.
LOC = lignes non vides hors commentaires `//`, selon le scanner AST du projet.
Le point de départ est l’état de travail utilisateur, conservé dans
`.local/refactor-measured/before.tgz`, pas HEAD.

| Passe | Production retirée | Variation tests | Branches retirées |
| --- | ---: | ---: | ---: |
| HTTP peer : URL et décodage partagés | 42 | 0 | 16 |
| Routage insert/delete commun | 33 | +9 | 10 |
| Prédicat de mutation locale et Set | 19 | 0 | 6 |
| Replay WAL et snapshot commun | 16 | 0 | 4 |
| Handlers de listes du simulateur | 43 | 0 | 8 |
| Noms explicites et wrappers retirés | 6 | 0 | 0 |
| Erreur de retour comme unique état du handoff | 8 | 0 | 0 |
| Branches sans effet du certificat réseau | 15 | 0 | 7 |
| **Total** | **182** | **+9** | **51** |

Production : **20 312 → 20 130 (-0,90 %)**. Tests : **21 177 → 21 186**.
Ensemble : **41 489 → 41 316 (-173, soit -0,42 %)**.
Fonctions de production : 1 073 → 1 070. Imbrication maximale : 5 → 5.
Références d’appels AST : 5 093 → 5 029 ; ce n’est pas un graphe d’exécution résolu.
Les 615 fonctions Test, 18 Fuzz et 1 352 symboles exportés sont conservés.
Les neuf lignes supplémentaires sont des fixtures déplacées vers les tests.
Aucun gain n’est attribué au formatage ou aux renommages seuls.

Le groupe routage des mutations passe de cinq fonctions à deux, de 88 à 55 LOC,
et de 24 à 14 branches. Le partage HTTP ajoute une indirection : tous les chemins
ne sont donc pas raccourcis. Les fonctions géométriques, les oracles indépendants
et les transitions nommées de capacité restent séparés.

Chaque passe a passé les tests ordinaires, vet et les tests race ciblés.
Le race complet final passe. Une comparaison de tous les corps Test/Fuzz avec
l’archive confirme la conservation des assertions, avec une liste explicite de
renommages autorisés. Trente comparaisons ancien/nouveau vérifient l’identité des
erreurs de validation des certificats réseau.
Les preuves sont dans `.local/refactor-measured/` (snapshots 00 à 08 et logs).

**Limite constatée :** la suite LONG complète lancée ensuite a échoué dans
`TestConvergence_JoinDuringRebalance` : un comptage après l’attente de stabilité
observe 490 au lieu de 500. Ce résultat interdit de déclarer la suite LONG verte.
La suite a également échoué sur la perte sévère de transferts et le path-fill. Trois répétitions isolées du join sur le point de départ ont passé ; cela ne suffit pas à attribuer l’échec intermittent au refactor. Le diagnostic était en cours lors
de la demande de transition CRDT. Le log brut est conservé dans
`long-final.jsonl`. Ce constat ne prouve pas à lui seul une perte durable.

## Correction des chiffres historiques

Le total précédemment annoncé de 479 lignes ne constitue pas une mesure isolée
fiable de refactor neutre et est retiré. La reconstruction des archives donne :

| État historique | Production | Tests |
| --- | ---: | ---: |
| Début de l’audit | 17 572 | 19 464 |
| Archive après corrections | 17 590 | 19 650 |
| Avant nettoyage distribué | 20 438 | 20 812 |
| Scan après ce nettoyage | 20 182 | 20 902 |
| Départ des huit passes mesurées | 20 312 | 21 177 |

Ces étapes mélangent ajout du protocole, corrections et nettoyage. Le delta
historique de -256 s’accompagne de +90 lignes de tests ; le -223 annoncé n’est
pas isolable avec ces archives. Ne pas additionner ces chiffres comme une
réduction nette. La transition CRDT est à son tour un changement de protocole,
à mesurer séparément des huit passes neutres ci-dessus.


## Runtime causal seul — 2 novembre 2026

Cette passe part de l'état de travail causal déjà qualifié, après la simplification
neutre de la trie. La compatibilité historique n'est plus un objectif.
Les lignes des tests retirés ne sont pas comptées comme une réduction de production.

| Périmètre | Avant | Après | Réduction |
| --- | ---: | ---: | ---: |
| Production Go du dépôt | 28 207 | 22 702 | 5 505 lignes, 19,52 % |
| Paquet `indexus` | 10 076 | 5 844 | 4 232 lignes, 42,0 % |
| Source des paquets importés par `cmd/node` | 22 941 | 17 928 | 21,85 % |
| Indicateurs de branche de production | 5 920 | 4 823 | 18,53 % |

La fermeture d'imports compte des paquets complets, pas les seules fonctions
retenues par le linker. Le dépôt entier n'a donc pas été réduit de moitié.

Le moteur local queue/WAL/collections, ses anciens transferts, ses snapshots S3,
son drain physique et ses routes HTTP sont supprimés. `Node` est une façade du
service causal durable ; avant raccordement, les opérations de données refusent
avec `ErrNotReady`. Les sources Go de `protocol`, `causal`, `cluster` et `mesh`
sont identiques au point de départ. Le protocole P2P, les reçus, les fences et le
commit Bolt groupé ne sont pas réimplémentés dans la façade.

187 tests propres aux fonctions retirées sont archivés et retirés, pas déclarés
passants. Les tests de partitions, phases, reçus, écritures uniques, lectures,
agrégats et compaction causaux restent présents. Les fixtures Node conservées
utilisent maintenant des services causaux et des disques Bolt. Trois tests de
frontière vérifient l'absence de fallback, le rejet de configurations invalides et
l'absence des anciens endpoints de transfert. Total : 796 → 612 fonctions Test.

La campagne équilibrée de 500 000 items passe : 575 000 mutations acquittées,
475 000 vivants, 25 000 tombstones, 7 489 préfixes et tous les reçus exacts après
réouverture. Trajectoire : 1 → 4 → 8 → 5 → 4 → 3 → 2 → 1 ; montée scriptée,
compaction automatique. Quatre lectures exactes pendant le froid, aucune
indisponible. Transport en mémoire entre les vrais handlers, disque Bolt fsync,
32 workers et groupage maximal de 2 ms ; ce n'est pas une mesure WAN.
P95 des insertions : 37,55 / 38,19 / 45,39 ms. Compaction : 215,68 s, contre
138,98 s sur la campagne antérieure ; aucun gain de performance n'est revendiqué.
La campagne 500k précède l'ajout du garde d'entrée sur l'identité zéro ; ce garde
ne change pas les identités valides du banc et a son propre test race.

Build et vet passent. Les paquets modifiés passent sous race après correction
du maintien de l'historique de chaleur lorsqu'aucune action de downscale physique
n'est configurée. Les couches causales, stockage et mesh passent aussi sous race.
Deux benchmarks conservés restent inconclusifs avec leur charge offerte et leur
budget de drain fixe : `TestScalerActivationReturnsEarlyAndForksStayUnique` et
`TestScalingSpawnsAreDonorOnly`. Ils sont exclus de la qualification race finale,
pas supprimés ni déclarés corrigés. Un échec de saturation du petit banc de
résumés sous la première exécution race concurrente passe sans changement
lors de la réexécution isolée et de la qualification séquentielle finale.

Preuves locales : `Cockpit/outputs/indexus-causal-only-2026-11-02/` : état avant,
mesures AST, manifeste des tests retirés, patch de cette passe et logs bruts.
Aucun commit, push ou déploiement n'est inclus.

Le complément adversarial de 20 000 items passe aussi sur les sources finales :
23 000 mutations, 19 000 vivants, 3 777 préfixes, reçus exacts après réouverture et
compaction automatique 8 → 1 en 17,62 s. Les scripts locaux sont vérifiés avec
`bash -n` ; ils ne sont pas exécutés dans cette qualification.

## Optimisations parallèles — 2 novembre 2026

Cette passe part exactement de l'état causal seul ci-dessus. Elle sépare quatre
responsabilités, sans ajouter de validateur global :

- `DataStore.PlanningStats` fournit des compteurs dérivés par zone, mis à jour
  dans la même transaction que records et reçus. `Items` compte les vivants et
  `Bytes` reproduit exactement la taille du payload de `DataSnapshot.Seal`.
  Ni ces compteurs, ni le planificateur ne donnent une permission d'écriture.
- `QueryPrefix` conserve la couverture de tous les détenteurs et les refus
  frozen/uninstalled, mais filtre collection/chemin avant de décoder ou envoyer
  les records. Une projection de lecture privée remplace le modèle historique
  Collection/Zone dans le runtime ; ce modèle reste l'oracle des tests de parité.
- Les échanges de connaissances référencent un bundle complet déjà validé par
  son hash. Cache miss : refus avant dispatch, puis un retry avec le bundle.
  Les caches sont bornés et liés au Store du Service ; restart/éviction ne font
  que réintroduire un échange complet. Les fences restent transactionnelles.
- L'autoscale distingue octets, nombre d'items et pression du processus. Un
  provisionnement lent, son cooldown ou son échec ne bloquent plus à eux seuls
  les écritures. La protection mémoire mesurée et la capacité durable restent
  actives ; les appels de provisionnement ont une deadline, y compris le body.
  HOT_SPLIT produit un seul ADD canonique, avec soulagement calculé d'après les
  propriétaires résultants, y compris lorsque parent et enfant partagent un ID.

Avec le même scanner que la passe précédente, la production passe de **22 702
à 22 358 LOC** (−344, −1,52 %) et `indexus` de **5 844 à 4 976** (−14,85 %).
Les tests passent de 25 372 à 27 826 LOC. Ce n'est pas une division par deux du
dépôt : une partie de la simplification du runtime déplace l'ancien modèle dans
les tests, et les compteurs/cache ajoutent du code avec de nouvelles propriétés.
Le périmètre physique Collection/Zone + projection passe de 1 333 à 234 lignes
runtime (−82,4 %), tandis que 1 176 lignes de modèles sont conservées en tests.

La planification de huit zones/8 192 records passe d'environ 68,5 ms pour
Inventory + Seal à 28,8 µs pour PlanningStats (23,6 Mo → 14,7 Ko d'allocations).
Ce microbenchmark mesure une lecture de planification, pas le débit d'insertion.
Sur un échange stable après Join à deux nœuds, les tailles JSON passent de
2 435 à 907 octets par requête et de 2 093 à 565 octets par réponse comparable.
L'omission uniforme des champs zéro de Request/Response réduit ensuite le banc
JSON final à 1 833 → 295 octets pour requête full/référence et 1 818 → 280 pour
réponse full/référence. Ces mesures viennent de fixtures distinctes (identités
et hashes variables) ; les différences entre campagnes ne sont pas un ratio
exact sur un même payload. Les valeurs non nulles et les refus restent transmis.
Un changement de faits exige encore un bundle complet ; ce n'est pas un
protocole de deltas fins pendant une tempête de topologie.

Deux régressions apparues pendant l'intégration ont été détectées par les tests
conservés, puis corrigées : le Writer masquait les refus de capacité et la
compaction conservait son drain après un refus du survivant. Tous deux
confondaient une réponse avec référence de connaissances et une absence de
réponse. Le prédicat commun reconnaît maintenant les deux formes, après
validation du contenu ou de la référence. L'overlay rétablissant l'ancienne
condition fait échouer le nouveau test du Writer ; le test existant de refus de
compaction reste inchangé.

Les seules adaptations sémantiques des tests existants concernent l'admission
pendant provisionnement et le contrat HOT_SPLIT à un seul ADD : la demande de
soulagement réalisable est validée, l'ancienne demande irréalisable reste un cas
explicite `ErrSafeSplitInsufficient`. Aucun test existant n'est retiré dans cette
passe. Les compteurs sont vérifiés après retry, rollback, erreur de capacité,
batch partiellement refusé, transfert et réouverture. Les références sont
vérifiées sous race après perte d'ACK, éviction, restart, corruption, Join,
freeze local sans changement de hash et appels concurrents.

Limites conservées : fan-out de lecture global et séquentiel, absence de
snapshot atomique distribué, charge indivisible refusée plutôt que déplacée
sans fin, retrait logique d'un vnode distinct de l'arrêt d'une machine.
Les tests d'absence de vol n'établissent pas une preuve de convergence pour
tous les ordonnancements ; la topologie reste validée et acquise par les
acteurs P2P, sans oracle global dans le runtime.

Preuves locales de cette passe :
`Cockpit/outputs/indexus-parallel-optimization-2026-11-02/`, avec snapshot avant,
logs bruts, carte typée actualisée et manifeste des tests. Les échecs de la
première intégration restent conservés dans le log ; ils ne sont pas remplacés
par les exécutions corrigées. Aucun commit, push ou déploiement n'est inclus.

Qualification finale : les six paquets `indexus`, `cluster`, `mesh`, `protocol`,
`causal` et `clusterwire` passent sous `-race -p 1` ; vet passe sur les sources
finales. Les tags d'omission JSON ajoutés ensuite ont leur qualification race
JSON/HTTP séparée. Le manifeste passe de 612 à 646 fonctions Test/Fuzz : aucun
test retiré, un renommage d'admission et 34 fonctions supplémentaires au total.
La suite initiale complète reste rouge dans son log ; les deux régressions
nouvelles sont corrigées, les deux saturations historiques de `internal/benchmark`
restent non conclusives. Elles ne sont ni supprimées ni présentées comme passées.

La nouvelle campagne équilibrée de **500 000 items passe** sur les sources
finales : 575 000 mutations, 475 000 vivants, 25 000 tombstones, 7 489 préfixes
et tous les reçus exacts après réouverture. Trois lectures exhaustives pendant
le froid sont exactes, aucune indisponible ; ce sont trois observations, pas une
garantie de disponibilité continue. Montée scriptée 1 → 4 → 8, puis retrait
automatique jusqu'à 1 ; les sept retraits natifs sont conservés dans le rapport.

| Mesure 500k | Avant | Après |
| --- | ---: | ---: |
| P95 insertion, 1 vnode | 37,55 ms | 40,00 ms |
| P95 insertion, 4 vnodes | 38,19 ms | 43,23 ms |
| P95 insertion, 8 vnodes | 45,39 ms | 46,94 ms |
| Compaction automatique 8 → 1 | 215,68 s | 208,15 s |

Aucun gain global d'insertion n'est démontré : les P95 sont légèrement plus
élevés sur ce passage. Une seule campagne par version ne sépare pas précisément
le coût des nouveaux compteurs et la variabilité du disque. Transport en mémoire
entre vrais handlers, 32 workers, 2 GiB/capacité par Store et fsync groupé à 2 ms ;
aucune mesure WAN n'est revendiquée. Le pic de heap échantillonné est d'environ
1,14 GiB ; la mesure n'est pas un maximum RSS continu.

Le complément adversarial final de 20 000 items passe aussi : 23 000 mutations,
19 000 vivants, 1 000 tombstones, 3 777 préfixes et reçus exacts après réouverture.
La compaction automatique 8 → 1 prend 17,83 s. Le test conserve la concentration
à 90 % dans quelques chemins et les mêmes assertions d'exactitude.

Les prochaines surfaces à examiner restent les lectures à tous les détenteurs,
le renvoi de bundles complets quand les faits changent, et les endpoints de
monitoring `Count`/`Ownership` qui parcourent encore un inventaire complet.
La présente passe n'établit pas un scale linéaire du réseau.

## Checkpoints du runtime et qualification — 2 novembre 2026

Les changements sont conservés localement sur `codex/p2p-runtime-checkpoints`.
Le premier checkpoint capture l'état de travail réellement présent, avec les
correctifs initiaux déjà implémentés par l'autre chat Indexus ; les lots suivants
sont revus et committés séparément. Aucun push ni déploiement n'est effectué.

| Checkpoint | État conservé |
| --- | --- |
| `7fc61a5` | Runtime causal et premiers correctifs : epochs de résumés persistés, contrôle du Holder physique, vue/index XOR, garde dense et admission disque |
| `37a04b3` | Cache des placements physiques validés, séparé de l'autorité d'écriture |
| `a3e39ab` | Verrous des sous-ensembles pendant les découpages et lectures d'agrégats |
| `cf3250b` | Inventaires paginés, erreurs de batch propagées, annulation et fallback construit à la demande |
| `ab8a3bb` | Organisation mécanique : `storage.Store`, `storage.Snapshot`, `meshhttp`, fichiers `set`, `settings`, `worker` |

Les archives de qualification initiale nommées `cbce56c` ont exactement le même
arbre Git que `7fc61a5` ; seul le message de ce checkpoint a été corrigé.
La série conserve l'ACK après commit/fsync et les fences transactionnelles.
Les caches de routage restent consultatifs ; aucun validateur global n'est ajouté.

Le renommage est contrôlé sur 292 fichiers Go par comparaison AST après le seul
remplacement des noms, chemins et littéraux d'architecture concernés. Les 690
fonctions Test/Fuzz présentes avant ce déplacement sont toutes conservées, ainsi
que leurs assertions. Les champs persistés, tags JSON et URI `/cluster/mesh`
restent identiques. Le nœud importe maintenant 18 349 LOC propres au projet et le
noyau avec HTTP 11 024 LOC, hors tests et dépendances tierces. Depuis le checkpoint
initial de cette série : production 22 748 → 23 123 LOC, tests 29 075 → 29 971.
Les nouvelles protections ajoutent du code ; aucun gain de LOC n'est attribué aux
renommages.

Qualification : compilation de tous les paquets/tests, vet et frontières
architecturales passent. La suite ordinaire complète passe hors les deux scénarios
historiques de surcharge, conservés et rejoués :
`TestScalerActivationReturnsEarlyAndForksStayUnique` et
`TestScalingSpawnsAreDonorOnly` restent non conclusifs. La qualification globale
`-race -p1 ./... -count=1` passe en excluant exactement ces deux scénarios déjà
exécutés normalement ; aucun autre test n'est exclu spécifiquement pour cette passe.
Les éventuels scénarios LONG restent soumis à leurs options habituelles.

Des tests permanents vérifient le redémarrage d'un enfant sans redémarrer son
parent, l'époque de résumé persistée, le rejet d'un message de l'ancien hôte après
MOVE et la sérialisation du contrôle de placement avec le remplacement du résumé.
Les nouveaux tests de lecture vérifient les collisions d'IDs géométriques, les
shards vides/non installés, le gel, les changements entre pages, l'épuisement des
reprises, les erreurs multiples et l'annulation depuis HTTP. Un test HTTP réel
transfère environ 46,6 Mo en 52 réponses bornées sous 1 Mo, avec une limite dure de
32 Mio et une erreur explicite pour un élément trop gros.

Les sondes isolées montrent, à 1 024 vnodes, environ 34 µs et 197 Ko pour une copie
de vue courante contre 68,5 ms et 18,3 Mo pour la reconstruction historique. Ce
n'est pas la latence d'une insertion : le routage normal utilise directement la
vue et le cache de placement. La projection dense de 2 048 lignes alloue environ
0,97 Mo contre 173 Mo dans l'ancienne sonde ; les méthodes de mesure ne constituent
pas une étude statistique de débit ni de RSS.

La campagne équilibrée finale passe sur `ab8a3bb` : 500 000 insertions,
575 000 mutations acquittées, 475 000 vivants, 25 000 tombstones, 7 489 préfixes et
tous les reçus exacts après compaction et réouverture. Montée scriptée 1 → 4 → 8,
puis compaction automatique jusqu'à 1 en 207,55 s. Trois lectures exhaustives
pendant la compaction sont exactes ; deux autres sont temporairement indisponibles.
Le test exige des erreurs explicites et aucun résultat partiel présenté comme
complet. Il n'établit pas une disponibilité continue pendant les transferts.

| P95 d'insertion | Passe précédente | Checkpoint final |
| --- | ---: | ---: |
| 1 vnode | 40,00 ms | 30,52 ms |
| 4 vnodes | 43,23 ms | 40,45 ms |
| 8 vnodes | 46,94 ms | 55,67 ms |

La compaction précédente prenait 208,15 s. Une seule campagne par version ne
permet pas d'attribuer les écarts au code ; aucun gain global de latence n'est
revendiqué. Le complément adversarial de 20 000 items passe également :
23 000 mutations, 19 000 vivants, 1 000 tombstones, 3 777 préfixes et reçus exacts
après réouverture ; compaction 8 → 1 en 18,30 s. Les deux campagnes utilisent le
transport en mémoire entre les vrais handlers, 32 workers, 2 GiB par Store et
Bolt avec fsync groupé à 2 ms. Le pic de heap échantillonné du banc 500k est de
1 099 190 984 octets, incluant clients/oracles ; ce n'est pas le RSS d'un nœud seul.

Limites conservées :

- Le watermark de pagination est le `tx.ID` local. Tout commit peut invalider une
  lecture ; sous écritures continues les huit reprises peuvent retourner
  `ErrReadChanged`, également reconnaissable comme `ErrNotReady` via HTTP.
- La pagination borne chaque réponse d'inventaire, pas la mémoire du résultat
  complet réassemblé par l'appelant.
- `copyAndMirror` envoie encore un snapshot de transfert complet pour `preload`.
  Un gros handoff HTTP peut dépasser 32 Mio. Le streaming de ces transferts reste
  une étape distincte ; le test HTTP de lecture ne qualifie pas ce chemin.
- Le fan-out de lecture reste global, les bundles de connaissances restent complets
  lorsqu'ils changent, et le scale linéaire du réseau n'est pas démontré.

Preuves : `Cockpit/outputs/indexus-checkpoints-2026-11-02/` et
`Cockpit/outputs/indexus-runtime-fixes-2026-11-02/` : manifestes, revue mécanique,
logs bruts, checkpoints, benchmarks et rapports volumétriques. La carte typée
actualisée est enregistrée dans le dossier `graphs` du premier chemin.

## Lectures pendant compaction et saturation — deuxième passe du 2 novembre 2026

Checkpoints locaux supplémentaires :

| Commit | Changement |
| --- | --- |
| `5d9247f` | Copie typée des connaissances et premier amortissement du décodage de contrôle |
| `95731d9` | Journal transactionnel des zones nées pendant une copie chaude, séparé de l'autorité |
| `0286309` | Politiques de lecture explicites, cache borné et fan-out de quatre hôtes |
| `351e96a` | Simulations raccordées aux messages et à l'admission du runtime ; audits de cache supplémentaires |
| `73ec0a2` | Marqueur de fallback HTTP booléen, sans texte d'erreur brut dans les en-têtes |

Les deux tests de saturation historiques n'ont été ni exclus ni assouplis.
Leur configuration est bien `logical-batch`, sans fsync, 12 000 items offerts à
4 000/s, 32 workers et 30 s de drain. Avant cette passe : respectivement
9 682 et 9 469 ACK ; les expirations faisaient échouer la classification sans
corruption des ACK, des agrégats ou des owners. Ce sont donc des scénarios de
charge et de délai, pas une preuve de violation du single-writer.

Le profil CPU conservé indique notamment 25,57 s cumulées dans la copie des
connaissances par JSON et 27,71 s dans `causalSnapshot` sur 140,32 s CPU mesurées.
Ces valeurs se recouvrent : elles ne s'additionnent pas. Le microbenchmark de
copie de 4 096 transferts passe de 12,38 ms / 2,69 Mo à 0,241 ms / 0,694 Mo pour
la copie typée. Il ne mesure ni un débit HTTP ni la latence d'une insertion.

Le journal évite ensuite une réécriture du document complet de contrôle à chaque
nouvelle zone pendant un transfert. La découverte demeure dans la même
transaction que l'insertion ; seuls les gels et décisions explicites modifient
l'autorité. Les tests couvrent rollback, réouverture, zones parent/enfant de même
ID, ordre des gels et maintien de la fence d'écriture. La validation storage
complète avec `-race` passe. Les deux scénarios de saturation passent après ce
changement et passent de nouveau dans la suite ordinaire complète. Le premier
run rapporte 1 556 ACK/s sur sa phase de charge : cela ne prouve pas que le
système soutient indéfiniment les 4 000 opérations/s offertes.

Les politiques `fresh`, `cached` et `stale-if-error` sont décrites dans
[read-modes](protocol/read-modes.md). Un test arrête une vraie compaction avant
`install-zone` : la lecture fraîche attend puis réussit après installation ; le
cache répond aux frontières de transfert sans changer l'autorité d'écriture.
Un cache froid, expiré ou non retenu n'apporte pas cette disponibilité.
`max_age` borne l'âge d'observation local, pas la fraîcheur de tous les résumés
distants. Les lectures fraîches ne sont pas des snapshots transactionnels globaux.

Cinq scénarios de simulation activés explicitement passent avec `-race` :
partition/remise en réseau, écritures/suppressions aux ingress, path-fill/cache,
admission réelle du stockage et transfert à froid interrompu avec modes de
lecture. Le transport injecte maintenant les pertes sur `stage-zone` et
`install-zone`, et compte aussi les transferts réussis. Deux attentes historiques
ont été raccordées au runtime : `deep=false` demande du routage, pas un cache ;
un nœud sans stockage initialisé ne peut pas acquitter deux écritures en RAM.
Le scénario d'admission vérifie désormais un refus explicite pour un gros item,
la poursuite des petites écritures et l'idempotence du replay. Les assertions de
conservation et de suppression sont maintenues. Tous les scénarios LONG ne sont
pas qualifiés par cette sélection.

La campagne adversariale 20k, avec Bolt et fsync, passe sur le code `351e96a` :
23 000 mutations/reçus, 19 000 vivants, 1 000 tombstones, 3 777 préfixes exacts
après compaction et réouverture. Trace : 1 → 4 → 8 → 5 → 3 → 2 → 1. Quatre
lectures de cache et trois inventaires stricts sont exacts ; zéro indisponibilité
observée dans cette passe. Le cache est préchauffé et l'audit strict indépendant
reste obligatoire. Les résultats ne remplacent pas la campagne 500k précédente,
qui n'a pas été rejouée sur ces changements.

| P95 insertion, adversarial 20k | Passe précédente | Cette passe |
| --- | ---: | ---: |
| 1 vnode | 18,10 ms | 16,15 ms |
| 4 vnodes | 36,81 ms | 29,22 ms |
| 8 vnodes | 41,75 ms | 34,94 ms |
| Compaction 8 → 1 | 18,30 s | 17,39 s |

Une passe par version reste insuffisante pour une conclusion statistique. Toutes
les instances partagent toujours le CPU et le SSD de la machine locale. Les gros
`preload` HTTP ne sont pas encore streamés et peuvent dépasser 32 Mio ; la copie
typée ne réduit pas la taille des preuves sur le réseau. Le scale physique
linéaire, la disponibilité des lectures fraîches en panne permanente et le GC
sûr de l'historique des preuves restent à établir séparément.

Preuves de cette passe : `Cockpit/outputs/indexus-read-saturation-2026-11-02/`.

### Limite restante sur la charge diffuse avec fsync

La suite globale `-race` exécutée avant le dernier correctif de fusion échoue
uniquement sur les deux scénarios de saturation : délais d'acquisition dépassés,
2 419 indisponibilités dans le second, puis certaines vérifications finales
impossibles faute d'autorité stabilisée. Aucune alerte `DATA RACE` n'est présente
dans le log ; cela ne transforme pas ces scénarios interrompus en preuve de
convergence. Les autres paquets passent, dont mesh, storage, modèle et protocole.
Les tests et leurs délais restent inchangés.

Des runs CLI conservent ensuite exactement le dataset du test (seed 22, 12 000
zones diffuses, 4 000 opérations/s offertes), mais activent `durable-batch` et le
fsync. Le budget de drain reste de 30 s et aucun replay ralenti n'est utilisé.

| Variante | ACK | Expirations | P95 des ACK | Classification |
| --- | ---: | ---: | ---: | --- |
| Après journal, vagues de 64 | 9 815 | 2 185 | 26,67 s | inconclusive |
| Expérience vagues de 256 | 8 550 | 3 450 | 16,00 s | inconclusive |
| Premier recontrôle des fusions | 10 397 | 1 603 | 26,99 s | inconclusive |
| `ae1f9ba`, recontrôle et preuves déjà couvertes | 10 026 | 1 974 | 25,81 s | inconclusive |

L'expérience 256 est annulée : son p95 plus faible ne compense pas davantage
d'expirations. Mesurer seulement les ACK introduirait ici un biais de survivants.
Le patch expérimental est conservé hors dépôt. Les runs durables terminent leurs
acquisitions et vérifient 179 924 résumés sans écart, avec zéro erreur d'audit sur
les données acquittées ; ils ne satisfont toutefois pas le critère d'acceptation
de toutes les écritures dans le budget. Les variations entre passes empêchent de
revendiquer un gain global de capacité durable à partir de ces chiffres.

Le profil durable conservé (`durable-12k.cpu`) montre encore 26,55 s CPU cumulées
dans `readCausalControl`, 25,02 s dans `MergeCausal` et 19,41 s dans la maintenance
des résumés sur 113,65 s CPU ; ces temps se recouvrent. Le coût des reconstructions
de preuves/contrôle et leur interaction avec le writer Bolt restent des cibles
plus importantes qu'un simple agrandissement des lots.

Le checkpoint `ae1f9ba` supprime des commits inutiles sans modifier les droits :
recontrôle du lot après acquisition du writer, réutilisation du contrôle immuable
correspondant aux octets de la transaction, et validation puis abandon des preuves
historiques dont la fermeture canonique est déjà persistée. Un test avec 32
fusions concurrentes exige exactement un commit. Un replay connu ou dominé n'en
produit aucun, et les faits appris n'installent jamais de droit d'écriture.
Ce test passe cinq fois avec `-race`, ainsi que storage et causal complets.

### Qualification finale de `ae1f9ba` et budget des acquisitions

La suite ordinaire complète repasse sur `ae1f9ba` sans expression d'exclusion :
`go test -p 1 ./... -count=1 -timeout=8m`, code retour 0. Storage et causal
complets passent avec `-race`, ainsi que les tests ciblés des échanges/lectures et
les cinq simulations activées. La suite globale `-race` avec les deux charges
chronométrées n'a pas été rejouée sur ce dernier commit ; son échec précédent
reste conservé, sans qualification abusive de ces charges sous instrumentation.

Un paramétrage du pilote de benchmark, `-max-acquiring 1`, passe ensuite sur le
même dataset SHA256 `e401e50846903384d2d3cb7b4acb4fc31b552eebf6667538612968f82400eedd`,
avec fsync : 12 000 ACK, zéro rejet/indisponibilité, zéro écart de résumé et zéro
erreur d'audit. Charge en 19,88 s, p95 de bout en bout 15,63 s, p95 de service
125,07 ms. Quatre vnodes sont actifs à la fin, contre sept avec acquisitions
concurrentes non limitées. La politique s'arrête ici à la fin de la charge : ce
n'est pas une preuve d'atteinte de l'équilibre de capacité après le pic.

Cette observation montre l'intérêt de budgéter les migrations sur le SSD partagé.
`MaxAcquiring` est une option du pilote local, pas un nouveau validateur du
protocole ni une admission globale ajoutée aux nœuds de production. Le passage
au multi-hôte exigerait un budget de ressource local à chaque hôte, mesuré sur des
ressources réellement indépendantes. Le débit offert 4 000/s n'est toujours pas
soutenu : une partie importante de la latence est de l'attente dans le générateur.
Ce paramétrage améliore la complétion du run, pas une garantie de latence basse.

La campagne adversariale 20k rejouée sur `ae1f9ba` passe aussi : 23 000 reçus et
3 777 préfixes exacts après réouverture, quatre lectures de cache et trois
inventaires stricts réussis, zéro indisponibilité observée. Compaction 8 → 1 en
17,50 s. Les garanties conditionnelles de lecture restent celles de `read-modes`.
La campagne 500k n'a pas été rejouée dans cette passe.

Enfin, une inspection en lecture seule des fichiers du run diffus relève
165 724 160 octets de pages allouées dans les arbres `live`, 30 085 buckets live
imbriqués, 669 581 312 octets de fichiers et 12 315 571 octets au compteur `Owned`.
Ces compteurs mesurent des choses différentes ; leur écart ne prouve pas qu'une
compaction physique suffirait. Il motive une étude du coût du layout par zone
sparse et des réécritures de contrôle, avec benchmark comparatif avant tout
remplacement du format de stockage.

## Adresse, écriture et graphe unique — 2 novembre 2026

Le checkpoint `126dcd4` conserve une seule représentation validée des preuves dans
le cache du stockage. `TopologyReplica` reconstruisait déjà ce graphe ; une
seconde `Authority` était reconstruite et conservée en parallèle. Les requêtes
sur les grants et jetons terminaux consultent maintenant la même réplique via
une interface de lecture. La préparation d'une compaction réutilise aussi sa
réplique déjà validée. Aucun champ de protocole ni format persistant ne change.

Deux contrôles de successeur ont été supprimés après résolution par `Leaves` :
par construction, un jeton retourné par cette fonction est terminal. Le contrôle
contre la consommation d'un jeton arbitraire demandé pour préparer un transfert
reste conservé. Le gel local et la vérification de l'installation restent dans
la transaction d'écriture. Le partage du graphe ne partage jamais une ancienne
décision d'acquitter.

Des contre-exemples permanents montrent pourquoi l'adresse ne suffit pas : même
route XOR après gel, même route après redémarrage du disque gelé, même route sur
un disque neuf reprenant le nom du vnode. Les écritures sont refusées dans les
trois cas. Un oracle indépendant compare les résultats sur 256 adresses ; les
résultats de requête ne permettent pas de modifier le graphe, et un jeton consommé
ne revient pas parmi les terminaux. Voir [adresse et droit d'écriture](protocol/write-authority.md).

Microbenchmark de reconstruction complète du cache, hors I/O, médiane de trois
passes de 200 ms sur le même jeu de faits :

| Transferts par zone | Temps avant → après | Octets alloués avant → après |
| --- | ---: | ---: |
| 256 | 0,971 → 0,680 ms | 0,824 → 0,572 Mo |
| 1 024 | 4,410 → 2,941 ms | 3,755 → 2,691 Mo |
| 4 096 | 17,658 → 12,251 ms | 15,813 → 12,041 Mo |

Le nombre d'allocations à 4 096 transferts passe de 33 052 à 20 687. Ce sont des
coûts de reconstruction des preuves lors d'un changement de contrôle, pas une
mesure de p95 d'insertion, de RSS ou de débit physique multi-machine.

La suite ordinaire complète passe sans expression d'exclusion. Noyau causal et
storage complets passent avec `-race`, ainsi que les scénarios ciblés des
transferts/lectures et les cinq simulations activées. Vet passe. La suite globale
`-race` avec ses deux charges chronométrées n'a pas été rejouée dans cette passe ;
sa limite de délai précédemment documentée reste ouverte.

La campagne adversariale 20k passe avec fsync : 23 000 reçus et 3 777 préfixes
exacts après compaction et réouverture, quatre lectures de cache et trois
inventaires stricts exacts, zéro indisponibilité observée dans cette passe.
Retour 8 → 1 en 17,04 s. Le transport reste en mémoire entre les vrais handlers ;
ni le 500k ni une nouvelle qualification de débit diffus durable ne sont revendiqués.

Preuves : `Cockpit/outputs/indexus-authority-simplification-2026-11-02/`.


## 2026-11-02 — Contre-exemples de rejeu et engagement des données

Quatre défauts ont été reproduits avant correction : remplacement d'une copie
finale déjà scellée mais non installée (données, reçus, séquence ou source, même
après réouverture), recul d'une copie chaude par un snapshot final plus ancien,
panic lors de la réutilisation d'une opération entrante avec un jeton invalide,
et installation d'une première copie altérée avec la preuve source originale.
Dans ce dernier cas, le numéro de séquence identique ne liait pas les octets.

Le staging final conserve désormais son scellement et sa source. Les lots refusés
restent atomiques. La preuve `ZoneTransfer` engage les records et reçus gelés par
un `DataDigest` obligatoire, comparé lors de l'installation avec la séquence et
l'identité de la zone. Le réemploi d'un placeholder entrant comme opération
sortante est refusé avant d'indexer les sorties du certificat.

Le changement ajoute un champ et un calcul de scellement à l'émission par zone ;
il ne modifie pas le chemin d'insertion ordinaire et ne crée pas de validateur
global. Ce n'est ni une preuve de résistance byzantine ni une réparation
automatique d'un staging initial corrompu. Les anciens transferts locaux sans
empreinte sont refusés ; aucune migration des bases historiques n'est fournie.

La suite ordinaire complète passe sans exclusion, ainsi que vet. Les paquets
causal et storage complets passent avec `-race` ; les nouveaux contre-exemples
passent trois fois de suite avec ce détecteur. Les cinq simulations activées et
les scénarios ciblés de lecture, perte de messages, transfert et writer unique
passent aussi avec `-race`. La suite globale `-race` de saturation n'a pas été
rejouée.

La campagne adversariale 20k durable passe : 23 000 reçus et 3 777 préfixes exacts
après compaction puis réouverture, quatre lectures de cache et trois inventaires
stricts exacts, zéro indisponibilité observée. Trace 1 → 4 → 8 → 5 → 3 → 2 → 1,
réduction à froid en 16,89 s. Le transport reste en mémoire entre vrais handlers ;
aucun gain de débit physique, résultat WAN ou nouveau 500k n'est revendiqué.

Les journaux avant/après sont conservés dans
`Cockpit/outputs/indexus-protocol-challenges-2026-11-02/`.


## 2026-11-03 — Reçus sans duplication des anciennes valeurs

Le reçu conserve l'identifiant de requête, sa séquence, sa zone et l'empreinte du
record. La requête rejouée fournit le record : après comparaison de l'empreinte,
le stockage retourne la mutation à sa séquence originale sans la réappliquer.
La copie intégrale de l'ancienne valeur disparaît des reçus persistés et des
snapshots transférés. Le journal de rattrapage reste intégral ; aucun identifiant
historique n'est purgé. Voir [contrat et limites](protocol/compact-receipts.md).

Comparaison JSON avec l'ancien schéma `Digest + Mutation`, sur les mêmes valeurs :

| Dimensions des métriques | Ancien reçu | Reçu compact | Réduction |
| --- | ---: | ---: | ---: |
| 1 | 260 octets | 191 octets | 26,5 % |
| 256 | 2 197 octets | 196 octets | 91,1 % |
| 4 096 | 36 007 octets | 190 octets | 99,5 % |

Ces chiffres concernent le reçu, pas le snapshot complet, les pages Bolt, la RSS
ou le débit. La petite variation de taille du nouveau reçu vient de l'encodage
JSON de son empreinte. Le format des reçus change sans migration historique.

Preuves locales : `Cockpit/outputs/indexus-compact-receipts-2026-11-03/`.

La suite ordinaire complète passe sans exclusion, ainsi que vet. Causal et storage
complets passent sous `-race`, et les nouveaux cas de rejeu/encodage passent trois
fois de suite avec le détecteur. La campagne adversariale 20k avec fsync passe :
23 000 reçus et 3 777 préfixes exacts après compaction puis réouverture, quatre
lectures de cache et trois inventaires stricts exacts, zéro indisponibilité
observée. Trace 1 → 4 → 8 → 5 → 3 → 2 → 1, réduction à froid en 15,12 s.
Ce temps d'une passe ne démontre pas un gain de débit ou de latence. Transport
en mémoire entre les vrais handlers ; pas de nouveau résultat 500k ou WAN.

Les cinq simulations explicitement activées passent avec `-race`, ainsi que les
intégrations ciblées de lectures, perte de messages, handoff, writer unique,
knowledge et inventaires. La modification d'une empreinte de reçu non nulle est
refusée par le contrôle source sur trois passes `-race`. La suite globale de
saturation sous `-race` n'a pas été rejouée.
