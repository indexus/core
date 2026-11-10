# Nettoyage Go : rapport avant / après

## Périmètre de la deuxième passe

L'état « avant » est celui du début de cette passe, **après** le nettoyage précédent.
Il a été figé avant les modifications dans `.local/cleanup-round2/before-source.tgz`.
Les changements déjà présents dans le workspace sont conservés.

Trois axes ont été analysés en parallèle : agrégats `Set`, stockage et protocole
binaire `/sets`. Cette passe modifie six fichiers de production et ajoute cinq
fichiers de tests/benchmarks. Aucun format de base, contenu de collection ou
service actif n'a été modifié.

## Changements fonctionnels

| Avant | Après |
| --- | --- |
| Timestamp et méthodes d'expiration dans `Set`, sans utilisateur réel | Expiration gérée uniquement par le cache de lecture qui l'utilise effectivement |
| Mutex alloué séparément pour chaque `Set` | Mutex directement intégré dans la structure |
| Copie d'un `Set` créant puis remplaçant une map vide | Construction directe de la copie, valeurs toujours isolées |
| Code de remplacement d'une entrée répété dans deux méthodes | Une seule implémentation |
| Buffers de colonnes binaires copiés vers un contenu temporaire puis vers la réponse | Colonnes écrites directement dans le buffer final préalloué |
| Tableaux de travail alloués pour chaque profondeur demandée | Allocation uniquement pour les profondeurs réellement présentes |
| Décodeur d'enveloppe allouant à partir du compteur annoncé | Compteur borné par les octets disponibles avant toute allocation |
| Liste temporaire des clés et largeurs lors du décodage binaire | Lecture directe dans le buffer de réception |
| Dictionnaire de doublons ajouté après le tri d'un snapshot | Comparaison des voisins déjà triés |
| Deux décodages de clés physiques utilisant `SplitN` | Helper commun utilisant `bytes.Cut` |

Les octets d'un exemple `/sets` connu sont vérifiés explicitement. Les digests de
snapshots, l'ordre des entrées appelantes, les doublons et les snapshots vides
sont couverts par des régressions. Les données malformées provoquent une erreur,
sans allocation dictée uniquement par leur en-tête.

## Mesures avant / après

Même machine Apple M1 Pro, Go 1.26, mêmes scénarios avant et après. Valeurs
médianes de cinq répétitions pour `Set` et `/sets`, trois pour le stockage.
`B/op` désigne les octets alloués pendant une opération, pas la RAM conservée
par le processus ni son RSS.

| Opération | Avant B/op | Après B/op | Variation | Allocations avant → après |
| --- | ---: | ---: | ---: | ---: |
| Construction `Set` vide | 120 | 80 | −33,3 % | 3 → 2 |
| Construction `Set` de résumé | 208 | 168 | −19,2 % | 5 → 4 |
| Copie d'un `Set` de 128 entrées | 18 112 | 18 024 | −0,5 % | 266 → 264 |
| Encodage `/sets`, 1 024 entrées, précision 8 | 179 753 | 142 872 | −20,5 % | 87 → 66 |
| Encodage `/sets`, 1 024 entrées, précision 96 | 198 504 | 150 360 | −24,3 % | 263 → 66 |
| Seal de 64 records | 41 095 | 34 261 | −16,6 % | 403 → 394 |
| Seal de 1 024 records | 866 889 | 733 605 | −15,4 % | 6 179 → 6 158 |
| Décodage d'une clé de zone | 72 | 24 | −66,7 % | 6 → 5 |

Les temps médians passent de 70,8 à 66,3 µs pour l'encodage profond, de 1,73 à
1,60 ms pour le seal de 1 024 records et de 318,5 à 285,1 ns pour une clé de
zone. Les projections denses varient de −3,3 % à +1,2 % selon leur taille : pas
de gain CPU global démontré sur cette opération. Des tâches partagent la machine ;
les petites différences de temps ne constituent pas une conclusion statistique.
Les buffers mutualisés d'`encoding/json` peuvent aussi faire varier les octets
mesurés pour les seals. Les réductions d'allocations du codec et des `Set` sont
stables sur les répétitions.

## Taille et organisation du code

| Mesure | Avant cette passe | Après |
| --- | ---: | ---: |
| Fichiers Go de production | 131 | 131 |
| Lignes de production | 29 509 | 29 494 |
| Octets des sources de production | 833 298 | 833 386 |
| Fichiers de tests/benchmarks | 192 | 197 |
| Lignes de tests/benchmarks | 31 070 | 31 351 |

Le nombre de lignes de production baisse légèrement ; sa taille textuelle reste
quasiment identique. Cette passe vise surtout les allocations et la suppression
d'état inutilisé. Les tests supplémentaires servent aux mesures reproductibles,
au contrat binaire et aux entrées malformées.

Le [nettoyage précédent](go-core-cleanup.md) avait retiré plus de 4 000 lignes
d'anciens moteurs de tests et de suites dédiées, ainsi que les branches de
compatibilité, stubs et options obsolètes. Ces suppressions ne sont pas comptées
une deuxième fois dans le tableau ci-dessus.

## Validation et limites

`go test ./...` réussit sur les 18 paquets ayant des tests, ainsi que
`go build ./...` et `go vet ./...`. `gofmt` et `git diff --check` sont propres.
Les résultats finaux sont enregistrés dans `.local/cleanup-round2/report.json`.
Les benchmarks bruts et leur comparaison machine sont dans le même dossier.
Le fuzzing des deux décodeurs a exécuté 111 194 entrées en environ onze secondes,
sans échec. Des tests ciblés avec `-race` couvrent les `Set`, projections, codecs
et contrats de snapshots.

Le nœud local n'a pas été redémarré et aucune donnée n'a été réécrite. Aucun
chiffre avant/après de RSS global n'est donc revendiqué. Les gains ci-dessus
concernent des opérations précises, pas une réduction équivalente de toute la
RAM du nœud. Aucun déploiement en production.

## Reproduction des mesures

```sh
go test ./indexus -run '^$' -bench 'BenchmarkSetConstruction|BenchmarkCloneReadSet|BenchmarkReadProjectionDense' -benchmem -benchtime=150ms -count=5
go test ./indexus -run '^TestSets' -bench '^BenchmarkEncodeSets$' -benchmem -benchtime=300ms -count=5
go test ./internal/storage -run '^$' -bench 'BenchmarkSnapshotSeal|BenchmarkStoredZoneKeyDecode' -benchmem -count=3
```

Le snapshot « avant » ne contient pas les nouveaux benchmarks : pour les rejouer,
copier les fichiers de benchmark correspondants dans une extraction temporaire.
Les bases utilisées par les tests sont temporaires et ne sont pas celles des
expériences.
