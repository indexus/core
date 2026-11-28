# Taille du code Go dans Indexus et cinq projets voisins

Comptage des lignes physiques des fichiers Go présents dans l’archive Git de
chaque révision. Les lignes blanches et commentaires sont inclus. La colonne
hors tests répartit tous les fichiers autres que `*_test.go`, les fichiers
générés identifiés, les répertoires de fixtures et les auxiliaires des
répertoires de test de premier niveau. Elle comprend donc aussi les
outils CLI et les bancs embarqués hors de ces répertoires. Les dépendances
externes et les autres langages sont hors périmètre.

| Projet et révision | Go hors tests | `*_test.go` | Auxiliaires de test | Go généré |
| --- | ---: | ---: | ---: | ---: |
| Indexus Core `e021e95d` | 53 654 | 69 233 | 0 | 0 |
| [etcd `84a45138`](https://github.com/etcd-io/etcd/tree/84a45138fcbfe684e5b85d598fd1ab17ad2f7e1f) | 88 976 | 97 593 | 17 024 | 17 012 |
| [Dgraph `e95fc265`](https://github.com/dgraph-io/dgraph/tree/e95fc26526adf3929315beba174d35f6a101003c) | 147 005 | 109 604 | 10 860 | 9 861 |
| [Weaviate `4c6a489e`](https://github.com/weaviate/weaviate/tree/4c6a489e47b899d4b4ca05b5b4e1eb5cd27dd534) | 424 047 | 890 285 | 27 131 | 284 408 |
| [bbolt `710ad699`](https://github.com/etcd-io/bbolt/tree/710ad6990eba6114d570b29710805338b70c0225) | 11 037 | 13 860 | 572 | 0 |
| [Badger `78b99b8b`](https://github.com/dgraph-io/badger/tree/78b99b8b0f014b539455186404697a0ff58c55f2) | 20 703 | 17 082 | 534 | 1 138 |

etcd est une référence clé-valeur distribuée. Dgraph couvre les graphes et
GraphQL, et Weaviate la recherche vectorielle côté serveur, les filtres et
leurs intégrations. Indexus place une partie de la recherche et du parcours
dans son SDK, qui compte séparément 17 966 lignes JS/TS hors tests. Les
moteurs embarqués bbolt et Badger fournissent des repères pour la couche
disque. Ils sont comparés ici comme dépôts complets avec leurs outils.

Core a une empreinte de code inférieure aux trois services distribués de
cet échantillon. Les nombres éclairent la taille à maintenir. Le coût
d’exécution se mesure avec les profils et les benchmarks. Dans Core, les
environ 4 300 lignes de Zonelog et 11 900 lignes de gestion du stockage
forment deux niveaux distincts. Le deuxième comprend aussi droits,
transferts et contrôles de visibilité. Les additionner pour comparer des
moteurs disque mélangerait ces responsabilités.

L’objectif de descendre sous 51 000 lignes Go reste une cible par rapport
à notre propre base. Les premières cibles sont le décodage et les
conversions redondantes dans les scans, puis les longues fonctions
d’orchestration. Les valeurs de référence incluent les lignes déplacées
dans les nouvelles fonctions de la même couche.

[Audit local des allocations](fingerprint-allocations-2026-11-28.md)
