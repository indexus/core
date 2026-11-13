# Revue du ZIP CRDT — 22 septembre 2026

Source : `indexus_crdt_protocol_2026-09-22.zip`, douze Markdown.
La [copie source et son empreinte](../../../archives/sandbox/core/docs/archive/crdt-target-2026-09-22/SOURCE.md)
sont conservées séparément de la spécification active. Ce document rend compte
de la relecture après la première transition CRDT ; il ne reprend pas son bilan
vert comme preuve suffisante.

## Résultat de la confrontation

Le modèle XOR + topologie convergente + autorité durable est bien celui du runtime.
La relecture a cependant reproduit **quatre défauts** sur la version précédente.
Les tests de régression ont été exécutés avant correction et leurs échecs conservés.
Une réussite de campagne longue ne signifiait donc pas une implémentation sans défaut.

| Obligation | Contre-exemple reproduit | Correction et preuve |
| --- | --- | --- |
| GC-1 / HND-2 | D transfère à J ; l’ACK de transfert tarde ; J rend l’autorité à D ; D ACK une nouvelle écriture ; le premier GC efface cette écriture | `CompleteCausal` conserve les régions réinstallées via un descendant du transfert initial, même si elles repartent ensuite. `TestCausalLateGCDoesNotDeleteReturnedAuthority` |
| READ-1 / AUTH-3 | J a installé les données et son grant, mais n’est pas activé ; son inventaire renvoie vide sans erreur | Inventaire, état d’activation, grants, placement et fences sont vérifiés dans la même transaction. Les régions vides sont aussi vérifiées. `TestCausalInventoryRefusesInstalledShadow` |
| MOVE-2 | Une copie entrante sans aucune ligne ne crée aucune réservation ; un MOVE peut commencer après son acceptation | Réservation de l’opération même vide et contrôle du MOVE dans la transaction de staging. `TestCausalEmptyPreloadReservesAgainstMove` |
| HOT-1 / REG-1 / PLAN-CRDT-1 | Avec un inventaire vide, un plan peut capturer de futures clés hors de sa région autorisée | Validation par inclusion des cellules XOR complètes ; planificateur régional corrigé. `TestValidatePlanRejectsExternalStealWithoutExistingRows` |

Les lectures utilisaient également deux captures distinctes pour construire la
liste des détenteurs et l’empreinte à comparer : elles dérivent maintenant d’une
même connaissance de contrôle. Cela ferme un intervalle où une liste périmée
pouvait être comparée à une empreinte déjà nouvelle.

Les logs initiaux sont `regressions-before.log`, `empty-reservation-before.log`
et `plan-before.log` sous `.local/protocol-review-2026-09-22/`.

## Géométrie et simplification

L’algèbre des régions vit maintenant dans `internal/protocol/region.go`.
Les plans et les certificats partagent cette implémentation. `internal/causal`
conserve un alias de type et deux fonctions de compatibilité ; il n’y a pas de
seconde formule d’ownership.

Pour un ADD régional, être situé dans un préfixe ne prouve pas que la cellule
entière y est contenue. Si tous les vnodes partagent un bit de tête, ce bit peut
rester libre dans leur cellule XOR. Le planificateur calcule donc le plus petit
préfixe contenant la nouvelle cellule et le donneur ; il peut devoir choisir la
racine. Le validateur exige aussi un propriétaire déjà présent dans le préfixe,
ce qui assure sa fermeture pour les anciennes responsabilités.

La fixture `TestRegionalAdd_BoundaryNeighborProtected` supposait à tort cette
fermeture. Des voisins témoins aux bits de tête la rendent réelle ; les assertions
sur le voisin extérieur sont conservées. Aucun seuil d’erreur n’a été assoupli.
La nouvelle validation a d’abord fait échouer cette fixture et trois autres
scénarios, conservés dans `geometric-validation.log`.

Deux contrôles complémentaires sont ajoutés : mutation de la vue renvoyée par
`Current()` (`CRDT-3`) et monotonie des cellules/domaines changés sous ADD concurrents
sur 64 ensembles et 256 clés (`ADD-1`, `PLAN-CRDT-1`). Les oracles XOR indépendants
existants restent en place.

## Correspondance avec les douze documents

| Source | Correspondance et limites du code |
| --- | --- |
| README, 01 — modèle | Trois couches séparées ; aucune autorité créée par une simple vue périmée. Hypothèses crash-recovery, sans rollback/clonage ni Byzantine. |
| 02 — mathématiques | XOR 96 bits inchangé. Cellules exactes et monotonie testées. La recherche `Owner` reste linéaire ; le trie mentionné est une possibilité, pas une optimisation livrée. |
| 03 — CRDT | Activations monotones, dots d’incarnation disque, dépendances, frontière contiguë, merge et anti-entropie. Une activation du mesh ajoute un vnode ; pas de publication atomique d’un groupe couplé. |
| 04 — handoff | Capture, miroir, freeze, émission irréversible, installation, reprise et GC. Publication reconstructible depuis l’identité du receveur et ses grants conservés. Le DAG mutable parent/enfant reste un modèle du noyau ; le mesh transfère des régions et reconstruit les agrégats à la lecture. |
| 05 — scaling | HotTrie, région complète, intents exacts, MOVE explicite. Le provisionnement automatique d’un MOVE n’est pas câblé comme un ADD. Les offres sont indicatives, les réservations sur disque décident de l’admission. |
| 06 — bornes | Pas de délai maximal asynchrone, pas de snapshot global, pas de réplication des données. La capacité mesurée couvre les données encodées ; les pages Bolt, les preuves et les frais du système de fichiers nécessitent de la marge séparée. Aucun quota intégral du volume disque n’est revendiqué. |
| 07 — modules | Géométrie dans `protocol`, CRDT dans `causal`, transactions disque dans `cluster`, échanges/reprise dans `mesh`, intégration dans `indexus`. Les noms de dossiers proposés ne justifient pas de fusionner les responsabilités. |
| 08 — invariants | Matrice active dans `verification.md`. AUTH-1/2/3/4, CRDT-3, ADD-1, PLAN-CRDT-1 et MOVE-2 alignés sur la nouvelle nomenclature. Les preuves restent bornées et nommées. |
| 09 — migration | Quorum retiré ; anciens disques refusés sans migration explicite. Cette revue renforce les garanties après ce retrait ; elle ne constitue pas un convertisseur des anciens formats. |
| 10 — retrait futur | REMOVE, W1 et balloons restent hors chemin actif. Aucun OR-Set de retrait ajouté. |
| 11 — algorithmes | Mise en œuvre avec régions couvrant aussi les clés absentes. Autorité résolue avant le hint XOR. Limite de forwarding avec erreur explicite. Pas de compaction/checkpoint de preuves ni de données multi-writer. |

Le pseudo-code de frontier ne doit pas se lire comme un simple maximum des
compteurs reçus : cela accuserait réception d’opérations manquantes. La frontière
locale n’avance que sur des dots validés contigus. Le transfert transporte encore
la fermeture complète des preuves ; le checkpoint compacté du document reste
une évolution à spécifier et vérifier.

Le bottom-up complet des zones matérialisées, les activations groupées, la
compaction et le quota du volume physique ne sont donc pas marqués « implémentés ».
Les résultats des tests du noyau ne sont pas utilisés pour prétendre que ces
mécanismes sont tous raccordés au runtime causal.

## Mesures de cette revue

Même scanner AST et même définition des LOC que la transition précédente :
lignes Go non vides hors commentaires `//`, hors dépendances et artefacts.
La référence est l’état de travail avant cette revue, archivé dans `before.tgz`.

| État | Production | Tests/fixtures | Branches production |
| --- | ---: | ---: | ---: |
| Avant revue | 20 673 | 23 182 | 4 152 |
| Corrections, avant simplification du validateur | 20 771 | 23 402 | 4 180 |
| Validation géométrique partagée finale | 20 757 | 23 402 | 4 174 |
| **Variation nette** | **+84** | **+220** | **+22** |

La seconde passe retire 14 lignes et six branches au validateur intermédiaire ;
elle achève aussi le contrôle géométrique et n’est pas présentée comme un refactor
neutre isolé. Le bilan total est +304 lignes, six fonctions Test supplémentaires,
trois fonctions de production supplémentaires et une imbrication maximale inchangée
à cinq. Ces corrections de garanties ajoutent du code ; elles ne constituent pas
une diminution nette du dépôt.

## Validation finale

| Vérification finale | Résultat | Trace |
| --- | --- | --- |
| Tests ordinaires complets | PASS | `short-final.log` |
| Tests race complets | PASS | `race-final.log` |
| Analyse statique | PASS | `vet-final.log` |
| Correspondance invariants/tests | PASS | `doc-contract.log` |
| Fuzz régional, 15 secondes, deux workers | PASS, 696 366 exécutions | `fuzz-regional.log` |
| Campagne LONG complète | PASS, 20 scénarios de simulation | `long-final.jsonl` |

La première campagne LONG (`long.jsonl`) a aussi passé, avant la dernière
correction géométrique. Elle n’est pas substituée à la qualification finale.
L’empreinte des sources Go vérifiées est dans `source-sha256.json`. Ces résultats
restent une preuve d’ingénierie bornée, pas une garantie d’absence universelle de
bugs. Les liens locaux de la documentation active et le diff ont été contrôlés.
Les traces brutes et snapshots AST sont sous `.local/protocol-review-2026-09-22/`.
Aucun commit, déploiement ou effacement de données utilisateur n’a été effectué.
