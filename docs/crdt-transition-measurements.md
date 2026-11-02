# Mesures de la transition CRDT — 22 septembre 2026

Cette série R2 remplace un protocole. Elle ne constitue pas un refactor neutre.
La référence est l’état de travail conservé dans
`.local/crdt-transition/before.tgz`, après les [huit passes précédentes](refactor-measurements.md).
Le scanner `ops/audit/scan.py` mesure les sources Go, hors dépendances et artefacts :
lignes non vides hors commentaires `//`. Les nombres ne sont pas des lignes de diff Git,
car le dépôt contenait déjà une migration utilisateur non commitée.

| Mesure | Avant CRDT | Version causale | Variation |
| --- | ---: | ---: | ---: |
| Production | 20 130 | 20 673 | **+543 (+2,70 %)** |
| Tests et fixtures | 21 186 | 23 182 | **+1 996** |
| Ensemble | 41 316 | 43 855 | **+2 539 (+6,15 %)** |
| Fonctions de production | 1 070 | 1 111 | +41 |
| Branches de production | 4 060 | 4 152 | +92 |
| Références d’appels AST | 5 029 | 5 168 | +139 |
| Imbrication maximale | 5 | 5 | 0 |
| Fonctions Test | 615 | 633 | +18 net |

## Où le code change

| Package | Production avant | Après | Variation |
| --- | ---: | ---: | ---: |
| `indexus` | 8 993 | 8 801 | -192 |
| `internal/cluster` | 2 110 | 1 545 | -565 |
| `internal/adapter/clusterwire` | 184 | 138 | -46 |
| `cmd/node` | 768 | 851 | +83 |
| `internal/causal` | 0 | 649 | +649 |
| `internal/mesh` | 0 | 614 | +614 |

Les trois packages existants ci-dessus retirent **803 lignes de production**.
Ce chiffre ne constitue pas une réduction nette : la géométrie des grants, les
frontières causales, l’anti-entropie et la reprise ajoutent du code ailleurs.
De plus, **1 156 lignes** de l’ancien modèle local sont conservées dans les quatre
fixtures `internal/cluster/legacy_*_test.go`. Elles ne sont plus liées au binaire,
mais restent dans le dépôt et dans le total des tests.

Raft, son transport de commandes et ses dépendances ont été supprimés. Les tests
d’élection propres à Raft sont retirés avec lui. Le scénario de départ logique
est remplacé par un déplacement physique, car REMOVE est explicitement absent de
v1. Les nouveaux tests couvrent certificats, régions vides, fusion, disques,
réordonnancement, partitions, transfert miroir et MOVE aller-retour. Le nombre de
tests seul ne prouve pas une meilleure couverture.

Une dernière relecture enlève quatre lignes de production : validation de clé
faite deux fois dans la lecture et variable intermédiaire inutile. Les noms et
imports sont harmonisés sans leur attribuer un gain de LOC.

## Conservation et évolution des garanties

Le XOR pur, ses oracles et les tests du noyau restent en place. L’autorité distribuée
change volontairement : une vue ne donne plus le droit d’ACK. L’ancien code public
de quorum est retiré ; cette série ne prétend donc pas préserver toutes les API.

Le test historique de path-fill sélectionnait le propriétaire de `@` d’après le
stockage de la feuille `aa`. Il utilise maintenant l’oracle XOR indépendant pour
la bonne clé. Ses assertions de lecture locale, remplissage et cache sont
conservées, et l’absence initiale de cache est vérifiée en plus. Douze répétitions
ont passé. Cette correction de fixture est déclarée, pas comptée comme une preuve
que l’ancienne campagne longue était verte.

Les résultats et limites de validation sont dans [runtime-audit](protocol/runtime-audit.md).
Snapshots AST, archives et logs bruts sont conservés dans `.local/crdt-transition/`.
Les échecs intermédiaires ne sont pas effacés. Aucun déploiement n’a été effectué.
