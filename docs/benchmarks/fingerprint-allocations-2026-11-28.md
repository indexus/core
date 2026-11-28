# Empreintes locales et taille du code — 28 novembre 2026

## Périmètre et objectif

Le point de départ est Core `b297dd43` et SDK `43980e5`. Le comptage
porte sur les lignes physiques, commentaires et blancs compris, dans les
sources suivies par Git. Les fichiers de test sont comptés à part et
`testdata`, `dist` et les dépendances installées sont exclus. Le Go
comprend le serveur, les outils et les bancs. Le SDK est compté sous `src/`.

| Périmètre | Hors tests | Tests |
| --- | ---: | ---: |
| Core, Go avant | 53 629 | 69 233 |
| Core, Go après cette passe | 53 641 | 69 233 |
| SDK, JS/TS | 17 966 | 15 889 |

La charte compte 11 882 lignes dans `internal/storage`, 6 433 dans
`internal/mesh` et 4 290 dans `internal/zonelog` avant modification.
Sur 2 175 fonctions Go hors tests, 32 dépassent 80 lignes et 10 atteignent
cinq niveaux de contrôle imbriqués ou plus. Le comptage AST inclut les
branches à l’intérieur des callbacks et compte les `else if` imbriqués.
Le générateur `load` atteint six niveaux sur 460 lignes. La mise en place
de l’agent dépasse 600 lignes avec quatre niveaux. Après cette passe,
31 fonctions dépassent 80 lignes et 10 atteignent toujours cinq niveaux.

L’objectif proposé pour une passe de simplification plus large est
**moins de 51 000 lignes Go hors tests**, environ −5 % de la référence.
Sur les fonctions de production retouchées, viser quatre niveaux de
contrôle au plus et une phase identifiable par fonction. Traiter d’abord
le stockage, puis les orchestrations de charge et de transfert. Compter la
taille totale des phases extraites pour éviter qu’un déplacement de code
soit interprété comme une réduction. Les fichiers de tests restent
hors cible.

## Profil et changement

`BenchmarkLocalSubtreeFingerprint/cold-result-cache` traite 512 lignes
sur un segment flushé, sur un Mac M1 Pro. Le cache du résultat est invalidé
à chaque opération. Les données et le cache de pages restent accessibles
au même moteur. Trois répétitions de 10 000 opérations par variante, dans
l’ordre base, candidat, candidat, base, base, candidat.

| Mesure, médiane | Base | Candidat |
| --- | ---: | ---: |
| Temps par empreinte | 272,865 µs | 192,688 µs |
| Octets alloués par empreinte | 243 633 | 112 792 |
| Objets alloués par empreinte | 8 737 | 3 102 |
| Clés parcourues par empreinte | 512 | 512 |
| Temps CPU utilisateur du processus de test | 2,87 s | 2,00 s |
| Pic RSS du processus de test | 16,19 Mio | 16,25 Mio |

Avant modification, la création de SHA-256, la sortie du hash et les
petits champs encodés pesaient une large part des allocations cumulées.
Le scan réutilise maintenant son hasher et un tampon pour encoder les
entêtes. La lecture emprunte les octets et métriques non encodés pendant
la durée de l’instantané. Les autres lecteurs conservent leurs copies.
L’admission liée aux droits, le parcours et la construction de la preuve
sont des étapes distinctes. Le format d’empreinte et la garde sont
vérifiés par les tests existants et les vecteurs de référence.

Dans le profil candidat, `page.row` représente environ 87 % des octets
alloués et le chargement des payloads environ 11 %. Côté CPU, le parcours
du merge et le SHA-256 restent les postes applicatifs visibles. Le RSS
de ce microbenchmark varie peu. La baisse des allocations cumulées mesure
le renouvellement des objets, tandis que le RSS instantané inclut les
pages de l’exécutable, le runtime et la mémoire retenue par le store.

## Qualification restante

Ce gain concerne le calcul d’une empreinte lorsque le cache de résultat
ne répond pas. Pour REM-157, il reste à isoler la portée de la preuve
limitée aux enregistrements directs d’un préfixe court, avec sa propre
identité et la garde autour du chargement. Pour REM-156, mesurer le coût
d’un commit dans une autre branche et dans la branche observée avant de
choisir une politique d’invalidation. La prochaine optimisation du scan
doit vérifier à quel moment l’itérateur de segment peut rendre ses
tampons, car le merge conserve des références jusqu’à son visiteur.

[Rejeu handoff et IVF](verified-read-handoff-2026-11-28.md) ·
[Contrat d’empreinte](../protocol/subtree-fingerprint.md)

## Vérification du décodage de segments

Le commit `e021e95d` applique aussi à `Snapshot.ScanWith` le test
géométrique déjà utilisé par `ScanContent`. Un segment dont les clés
sont hors de la plage peut être écarté avant la recherche de page. La clé
d’une ligne est allouée à sa taille exacte, ce qui évite une croissance
du tampon pour les identifiants longs. Le choix de la version MVCC et la
gestion des tombstones passent toujours par le même merge.

Banc local avec une lecture exacte, un document trouvé, des segments
flushés volontairement disjoints et des identifiants de 32 octets.
Trois passages de 120 000 opérations par version.

| Segments | Temps médian avant → après | Octets avant → après | Objets avant → après |
| ---: | ---: | ---: | ---: |
| 1 | 0,551 → 0,554 µs | 968 → 920 | 16 → 15 |
| 16 | 3,351 → 0,659 µs | 6 968 → 1 040 | 95 → 15 |

Le second cas mesure l’élimination des recherches inutiles dans les
plages disjointes. Un store où les segments se recouvrent exercera encore
le merge. La suite Go, `go vet` et les tests ciblés sous `-race` couvrent
les snapshots, les parcours, les empreintes et les lectures directes.

## Profil des écritures par lots

Dans `BenchmarkApply/batch-256` avec fsync sur Mac, l’encodage des
valeurs du WAL et la croissance du tampon représentent environ 56 % des
octets alloués cumulés du profil. Les données produites par le générateur
du banc y contribuent aussi. La synchronisation et les écritures système
sont visibles côté CPU, avec peu d’échantillons parce que le banc attend
le disque.

Un prototype local réserve en une fois les octets de chaque frame avant
encodage. Sur deux passages par variante, il réduit les allocations de
2 546–2 547 à 1 400 octets par insertion. Les temps par insertion se
recouvrent entre passages, dans une plage de 40 à 54 µs. Les tests ciblés
de reprise et de persistance passent. Le prototype reste hors de la
branche testée sur AWS. Il faut mesurer son effet sur la tenue du verrou
d’écriture avec des tailles variées et plusieurs écrivains.
