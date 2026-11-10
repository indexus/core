# Audit du protocole et des performances — 6 novembre 2026

Cet audit décrit les mesures avant alignement SDK. Le chemin actuel est
documenté dans [Alignement SDK](sdk-alignment.md) : l’adaptateur Python et
l’export des snapshots 3D ont depuis été supprimés.

Périmètre : les quatre services locaux, avec le même nœud durable et les
collections existantes. Aucun enregistrement applicatif n’a été ajouté ou
supprimé pour les benchmarks ; insertions et MOVE utilisent deux nœuds isolés,
arrêtés ensuite. Aucun déploiement en production.

## Origine des données

| Expérience | Chemin vérifié |
| --- | --- |
| Real Estate | SDK → `/sets`, `/set` et `/records` → Indexus |
| Drawing | SDK → `/sets` ou `/records` → Indexus ; aperçu JSON statique supprimé |
| Weather | URLs de blocs → proxy Vite → adaptateur local → `/records` de `LocalAssetData01` |
| 3D | Manifestes, LiDAR, orthophotos et contexte → même adaptateur → `/records` de `LocalAssetData01` |

Météo et 3D stockent actuellement des **blocs de contenu/LOD** dans Indexus.
Cela ne signifie pas une requête spatiale native du serveur pour chaque point
LiDAR ou chaque observation : le navigateur sélectionne les blocs et construit
ses Cubes et surfaces après réception. DVF et dessin utilisent leurs collections
spatiales directement.

Les réponses de manifestes météo, LiDAR, scènes, orthophotos et catalogue ont
été relues par HTTP avec `X-Indexus-Source: 127.0.0.1:21030`. L’adaptateur ne
lit jamais les fichiers de données d’origine pour répondre. Il vérifie les
parties, le SHA-256 et la longueur avant de mettre le contenu en cache.

Test de panne : adaptateur arrêté, le manifeste météo répond HTTP 500 alors que
le fichier existe sous `public/`. Il n’y a pas de repli statique silencieux.
Le proxy est maintenant actif par défaut en développement, même sans variable
d’environnement.

Les fonds OSM/MapTiler, polices, masque France et ressources d’interface restent
des ressources de référence externes/statiques. **La production n’est pas
certifiée par cet audit** : le générateur du build 3D peut encore embarquer des
snapshots. Sa publication doit router les URLs de données vers un adaptateur
Indexus pour offrir la même garantie ; aucun serveur distant n’a été modifié.

## Corrections

- Le budget `/records` est appliqué pendant les pages et partagé entre les
  détenteurs. Auparavant, il n’était vérifié qu’après accumulation de tout
  l’inventaire. Dépassement : aucune réponse partielle, HTTP 413.
- Budget de contenu : 10 000 enregistrements maximum et estimation de rétention
  de 64 MiB, incluant contenus, métadonnées et tombstones. Une page en cours par
  détenteur peut dépasser cette estimation avant rejet ; ce n’est pas une
  limite dure du RSS. Pages normales de 1 MiB, ligne RPC plafonnée à 32 MiB.
- Les lectures d’agrégats fraîches projettent les métriques avant de retenir ou
  transmettre les payloads. La lecture de contenus et les transferts complets
  conservent les payloads. Les gardes de couverture, gel et watermark restent.
- Lots `/sets` limités à 1 024 positions, dédupliqués avant exécution. Le SDK
  regroupe normalement ses demandes par 128. Dépassement HTTP 400.
- Adaptateur : une seule lecture en cours pour un même bloc, cache LRU borné à
  64 MiB, deux chargements amont, attente d’admission limitée à cinq secondes.
  La vérification gzip traite des fragments de 64 KiB sans conserver le fichier
  entier décompressé. La récupération du token a son propre verrou.
- 3D : les overviews dépassant 8 MiB, ou nettement plus coûteux que les tuiles
  visibles, restent en requêtes de tuiles annulables. Certains overviews de
  forêt/montagne font 27–37 Mo, avant même décompression.
- Un endpoint de bootstrap/MOVE sans schéma HTTP(S) est refusé immédiatement,
  plutôt que d’entrer dans une boucle de connexion impossible.

## Mesures

Machine Apple M1 Pro, boucle locale, données présentes, applications et tests
locaux actifs. Le générateur Python, les copies HTTP et le disque participent
au résultat. Ces valeurs ne sont ni une limite absolue du serveur ni une
estimation WAN. Les lectures ci-dessous contactent réellement Indexus, sans
cache du navigateur/adaptateur ; les agrégats utilisent le cache dérivé serveur.

| Lecture, 32 clients pendant 5 s | Débit | p50 | p95 | Erreurs |
| --- | ---: | ---: | ---: | ---: |
| Agrégat racine DVF | 10 675 req/s | 2,42 ms | 7,13 ms | 0 / 53 491 |
| Bloc météo, réponse HTTP ~0,47 MiB | 863 req/s, 404 MiB/s | 33,1 ms | 80,0 ms | 0 / 4 338 |

Les balayages courts couvrent 1, 8, 32 et 128 clients pour racine, zoom 8 et
lots ; 1, 8, 32 et 64 pour les gros contenus. Aucune erreur. Sur les contenus,
passer de 32 à 64 clients baisse le débit d’environ 418 à 352 MiB/s et augmente
le p95 de 83 à 161 ms. Ajouter des clients augmente donc la file, pas la capacité.
La mémoire Go retenue après GC est d’environ **211 MiB** après cette charge,
contre environ 200 MiB après démarrage ; le cache de lecture serveur est borné.

Le budget partagé des lectures client a été testé avec 256 appelants, alternant
contenus et agrégats : huit opérations admises, annulation des autres et
libération complète des places. Chaque requête distribuée peut interroger
jusqu’à quatre détenteurs en parallèle : huit admissions ne signifient pas
huit RPC internes au maximum sur tout le réseau.

Un `/records` racine avec `limit=1` est rejeté en ~8,6 ms, au lieu de charger
1,6 Go avant de constater le dépassement. Un lot de 1 025 positions est rejeté
en ~0,7 ms.

Projection sur 64 records contenant chacun un payload de 8 KiB :

| Page | Réponse JSON | Allocations/op | Temps/op |
| --- | ---: | ---: | ---: |
| Contenu complet | 531 054 octets | ~663 Ko | ~2,52 ms |
| Métriques seules | 5 358 octets | ~65 Ko | ~2,44 ms |

Le gain porte surtout sur les octets et la mémoire : le JSON canonique doit
encore être parcouru pour ignorer le payload. Un accès métrique strict sans
parcours du JSON demanderait un index transactionnel supplémentaire ; il n’a
pas été ajouté pour éviter une duplication persistante injustifiée.

Insertions : stockage fsync, environ 96–115 insertions/s avec commit individuel,
2 335–2 528/s avec commits groupés (~32 insertions/commit). **Ce ne sont pas les
chiffres HTTP de bout en bout.** Sur un nœud isolé, payload de 2 KiB, le chemin
HTTP complet mesure 39/s à un client, 293/s à huit et 558/s à 32 ; p95 respectifs
37, 44 et 112 ms. Authentification désactivée sur ces nœuds de test uniquement.
La durabilité n’a pas été désactivée pour ces mesures d’insertion/MOVE.

MOVE réel par HTTP : 448 enregistrements, 917 504 octets de payload, 32 zones,
en 0,85 s, démarrage de la cible compris. Payloads relus intégralement ; l’ancien
hôte route encore les lectures. Ce petit transfert local ne prédit pas celui
de collections géantes ni une panne réseau. Les tests de transferts perdus,
reprises, fence et concurrence complètent cette mesure.

## Validation et reproduction

Artefacts et scripts : `.local/protocol-performance-audit/`. Les données de
benchmark sont isolées des expériences. `report.json` rassemble les résultats ;
les journaux conservent les échantillons et les conditions.

Tests Go complets et ciblés avec détecteur de courses, tests Python de cache,
112 tests météo/3D et builds applicatifs sont exécutés. Le bundle 3D est
validé sans exporter une seconde copie des données statiques. Le test de coalescing des
contributions a été corrigé pour tenir compte du nombre de fenêtres d’une
seconde réellement écoulées : des commits fsync ralentis ne garantissent pas
que 64 écritures tiennent en une seule fenêtre.

```sh
go test ./...
go test -race ./internal/mesh ./indexus -run 'TestMetricsQuery|TestQueryBudget|TestReadContextsShare|TestContent'
python3 -m unittest discover -s scripts/local -p test_asset_gateway.py
go test ./internal/storage -run '^$' -bench 'BenchmarkCausalInsert/.*/durable-|BenchmarkInventoryPayloadProjection' -benchmem
```

Pistes restantes : profiler l’écart entre insertion stockage et ACK HTTP avant
de modifier les commits ; paginer les contenus côté client plutôt qu’augmenter
les budgets ; aligner le déploiement public sur l’adaptateur ; conserver une
concurrence client modérée et annuler les anciens chargements de vue.
