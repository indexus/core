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
