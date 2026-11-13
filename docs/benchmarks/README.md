# Benchmarks incrémentaux du cœur durable

Le banc appelle le véritable protocole `mesh.Service` et son stockage Bolt. Le
transport est en mémoire. Chaque nœud possède un vnode et sa propre base,
mais tous partagent le CPU et le disque de la machine de test. Ces résultats ne
constituent pas des mesures HTTP, réseau distant ou de scaling horizontal réel.
Le simulateur existant et ses tests de fautes restent inchangés.

## Première matrice

Depuis la racine du dépôt :

```sh
go run ./tools/benchmark \
  -profiles optimistic,normal,pessimistic,adversarial \
  -volumes 100,1000,10000 -rates 25,100,400 \
  -density ../dashboard/data/world_density_100k.csv \
  -nodes 2 -join-fraction 0.5 -workers 4 -writers 4 -queue 64 \
  -storage durable-batch -batch-ms 2 \
  -capacity 67108864 -drain 30 -sample 0.5 \
  -seed 22 -slow-factor 0.25 -out .local/benchmarks/example
```

Chaque volume repart de disques neufs. Les paliers sont de même **nombre
d’opérations**, pas de même durée. La rampe est discrète ; les changements de
profil restent dans des runs distincts. `-join-fraction 0` désactive l’arrivée du
nœud supplémentaire. Le join se déclenche à un index d’arrivée, conservé au replay.
Les identifiants de nœuds sont répartis régulièrement pour isoler le skew des
données de celui d’un placement de vnodes aléatoire.

Le pessimistic 250k après handoff atomique par zone est dans
[zone-handoff-250k.md](zone-handoff-250k.md).

Le mode de stockage est toujours inscrit dans la configuration et le rapport :

| Mode | Commit Bolt | Garantie de l’ACK |
| --- | --- | --- |
| `durable` | une transaction et un `fsync` par écriture | survit au crash selon le modèle disque du protocole |
| `durable-batch` | transactions concurrentes regroupées, un `fsync` par groupe | même garantie, chaque ACK attend le commit de son groupe |
| `logical` | une transaction par écriture, synchronisation physique désactivée | atomicité et reprise de processus seulement ; pas de garantie après panne machine |
| `logical-batch` | transactions regroupées, synchronisation physique désactivée | mêmes limites que `logical` |

`durable-batch` est le défaut du banc et du runtime `cmd/node` : jusqu’à 256
écritures concurrentes partagent un commit, avec une fenêtre de collecte de 2 ms.
Le 201 attend le succès du commit synchronisé ; la fenêtre ne borne pas la latence
du disque. Les modes `logical` et `logical-batch` restent des ablations explicites,
sans garantie de persistance après panne machine.

Chaque writer garde une réplique causale non autoritaire de la topologie, calcule
le propriétaire XOR, résout son placement physique courant et adresse directement
cet hôte. Chaque réponse transporte le delta causal manquant. Si un join ou un
MOVE rend la route ancienne, le détenteur durable relaie la requête avec le même
identifiant ; le writer fusionne la nouvelle vue et la requête suivante devient
directe. Le disque cible reste seul habilité à ACK : le cache du writer n’accorde
aucune autorité.
Le mutex du writer ne couvre que la lecture et la fusion de cette réplique : un
même writer accepte plusieurs appels simultanés et ne garde aucun verrou pendant
le transport ou le commit Bolt.

Le chemin de sortie doit être neuf : aucune ancienne preuve n’est écrasée.
Les grosses campagnes sont explicites, hors tests courts. Commencer petit avant
les volumes de 10 000 / 100 000 et répéter avec plusieurs seeds.

## Les quatre datasets, version 1

| Profil | Distribution |
| --- | --- |
| `optimistic` | Coordonnées diffusées uniformément en latitude/longitude, 16 collections équilibrées en espérance. Ce n’est pas une distribution uniforme en surface terrestre. |
| `normal` | 65 % autour de six centres géographiques fixes, dispersion gaussienne ; reste diffus. Les mêmes 16 collections limitent la concentration atomique. |
| `pessimistic` | Tirage avec remise dans le CSV empirique `lat,lng,time` mondial ; la densité est dans la fréquence des lignes, pas une colonne de poids. Le temps du CSV n’est pas utilisé. |
| `adversarial` | Une seule collection, hotspot atomique initial puis changement de hotspot par étapes ; dernière tranche diffuse. Chaque insertion reste une ligne unique. |

Le CSV n’est pas copié dans le dépôt. Son SHA-256 est enregistré. Les coordonnées
invalides provoquent une erreur, jamais une exclusion silencieuse. La localisation
utilise un Morton géographique synthétique longitude/latitude. La version 2 du
dataset encode chaque collection et chaque location sur 16 caractères BASE64,
soit 96 bits chacune. La location entrelace 48 bits de longitude et 48 bits de
latitude et occupe donc tout `ZoneID`; des coordonnées identiques restent
volontairement une zone atomique. La compatibilité d’encodage avec le SDK GPS
JavaScript n’est **pas** revendiquée.

`dataset.json` contient les valeurs exactes, les identités, le seed, la version et
l’empreinte de la source. Le replay utilise ces valeurs, sans relire le CSV ni
regénérer les coordonnées. Exemple :

```sh
go run ./tools/benchmark -dataset .local/benchmarks/example/01-optimistic-100/dataset.json \
  -rates 5,20,80 -nodes 2 -join-fraction 0.5 -out .local/benchmarks/manual-replay
```

Pour reproduire une campagne, conserver aussi sa configuration : les paramètres
de nœuds, capacité et concurrence ne sont pas récupérés automatiquement par
`-dataset`. Le replay automatique, lui, les conserve et ne change que les débits.
Les identités de disque et l’ordonnancement concurrent peuvent différer.

## Charge et diagnostic

Le producteur suit une horloge d’arrivées indépendante des ACK. Une file bornée
refuse l’excédent au lieu d’accumuler une mémoire illimitée. Les heures prévues,
présentées, commencées et terminées sont journalisées : on voit le retard du
générateur et l’attente dans la file. Les refus ne disparaissent pas des résultats.
Le taux observé d’arrivée est distinct du taux demandé.

`-progress-seconds 5` (défaut) imprime pendant le run une ligne compacte :
arrivées, ACK, refus, file, débits, valeur de l’agrégat racine `@`, retard de
`@`, conflits d’owner, vnodes, machines, spawns, transferts et lignes par
vnode. Dans un terminal interactif cette ligne est remplacée sur place ; en
sortie redirigée chaque rafraîchissement devient une ligne afin de préserver
l’historique du log. `phase=load|drain|settle|audit` distingue la période
d’insertion de la stabilisation sans nouvelle écriture. La valeur `@` vient de `Node.GetAggregates`, le même chemin public que
l’adaptateur HTTP ; le banc en mémoire ne démarre pas de serveur HTTP. Mettre
`-progress-seconds 0` pour désactiver. En arrière-plan, rediriger stderr puis
suivre le fichier avec `tail -f`.

La ligne porte aussi les compteurs du protocole de résumés sommés sur les
vnodes (`indexus.SummaryStats`) : `sum_acc` contributions acceptées,
`sum_drop=stale/notowner` refusées, `push_fail`/`poll_fail` RPC en échec,
`poll_chg` réparations apportées par les polls (ce que les pushes n'ont pas
livré), `pend` arêtes en attente et `flush_max` la passe d'envoi la plus lente.
Une racine en retard avec `pend=0`, `poll_fail=0` et `poll_chg` stable désigne
un cache dérivé incomplet, pas un transport en panne : c'est ce qui a révélé le
fold d'install exécuté avant l'activation (voir `scaling-vnodes-results.md`).
`INDEXUS_FOLD_TRACE=1` journalise chaque fold d'inventaire (déclencheur, zones
vues, zones dont le cache différait).

Au démarrage, `capacity:` rappelle deux plafonds synthétiques : les clients
(loi de Little, `workers / (2·latence + service)`) et les machines simulées
(`slots / service`, toutes requêtes confondues). Un débit offert au-dessus de
l'un des deux remplit la file du générateur par construction ; l'avertissement
propose le nombre de workers à viser.

`-quiet-seconds 30` garantit une période sans nouvelle insertion après le
drain des outcomes. Les pushes, pulls, updates et lectures de `@` continuent
pendant cette fenêtre. `-drain` reste le budget maximal de récupération et
borne donc la période calme effective.

Pour mesurer le scaling, multiplier débit, writers et workers avec les nœuds :

```sh
go run ./tools/benchmark \
  -profiles optimistic -volumes 10000,100000 \
  -node-counts 1,2,4,8 -rates 100,400 -scale-rates \
  -writers-per-node 2 -workers-per-node 4 \
  -join-fraction 0 -queue 4096 -slow-factor 0 \
  -out .local/benchmarks/scaling
```

Le débit offert par nœud reste ainsi constant. Utiliser `-join-fraction 0` pour
mesurer la capacité stable, puis une campagne séparée avec join pour mesurer la
fraîcheur des routes. Le profil `adversarial` contient une zone atomique : cette
partie ne peut pas scaler horizontalement sans HotTrie, puisqu’une zone conserve
exactement un writer autoritaire.

L’index calcule l’efficacité par rapport au plus petit nombre de nœuds du même
profil et volume. Ne comparer cette valeur qu’entre runs sans refus ; un débit
d’ACK calculé après abandon d’arrivées n’est pas une capacité utile.

Les retries gardent le même identifiant de requête et ont une échéance. Le miroir
qui refuse un freeze divergent est repris dans ce budget. Une phase de récupération
séparée intervient après la charge, puis l’oracle vérifie les données acquittées,
les payloads, les doublons autoritaires et la capacité encodée observée.

| Résultat | Signification |
| --- | --- |
| `pass` | Charge acquittée, pas d’erreur inattendue, audit et récupération disponibles. |
| `saturation_candidate` | Refus explicites de capacité ou de file ; les garanties contrôlées restent intactes. Cela ne prouve pas la capacité maximale du système. |
| `bug` | Violation d’une garantie ou erreur inattendue. Un replay lent réussi ne l’efface jamais. |
| `inconclusive` | Autorité indisponible, récupération ou observation incomplète. Ne pas conclure à une perte de données sans inventaire complet. |

Un run non passant est automatiquement rejoué à 25 % du débit par défaut.
Une réussite lente indique une sensibilité au débit, compatible avec une surcharge
mais aussi avec certains bugs de concurrence. Un échec lent ne suffit pas à déclarer
un bug : un disque plein ou une zone atomique restent saturés à faible vitesse.
Inspecter séparément `QueueRejected`, `CapacityRejected`, les erreurs et les traces.
Les bugs et les résultats non résolus font échouer la commande après conservation
des rapports ; la saturation attendue ne fait pas échouer la commande.

## Artefacts et courbes

À la racine : `index.html` et `suite.json`, avec liens vers chaque run et son replay.
Pour chaque run :

- `config.json`, `dataset.json`, `result.json` : paramètres et résultats complets ;
- `events.jsonl` : une issue par arrivée, horaires, retries et erreurs ;
- `samples.csv` : série mesh et série par nœud/vnode ;
- `report.html` : courbes SVG autonomes, sans CDN ni serveur ;
- bases `node-*.db` : état conservé pour diagnostic.

Courbes : débit présenté/acquitté, latence p95 depuis l’heure prévue, retard du
générateur, refus/indisponibilités, file, transferts pendants, staging, charge
encodée/capacité, divergence de vues, routages writers directs/relayés,
rafraîchissements, coefficient de variation des lignes, part du nœud le plus
chargé et nombre de vnodes connus. Par nœud/vnode :
lignes autoritaires observées et occupation. Les p95 sont calculés par intervalle,
sur les ACK pour la latence. `events.jsonl` permet de recalculer les distributions.
Une fenêtre sans ACK a une valeur graphique zéro, pas une preuve de latence nulle.

L’observation est séquentielle entre nœuds ; ce n’est pas un snapshot global.
Les lignes peuvent transiter entre deux observations. L’audit final sert de contrôle
de conservation. Les grants installés sont historiques, pas un nombre de writers.
Le coût de l’observation est mesuré : l’inventaire des lignes reste proportionnel
au volume et trop échantillonner peut réduire fortement le débit. Le compteur de
capacité, lui, est lu en temps constant depuis le total transactionnel vérifié.
La charge encodée exclut les pages Bolt et les preuves, comme dans le runtime.

## Mode compteurs : machines simulées et oracle des résumés

`-summaries` pilote le chemin complet `indexus.Node` (fold same-vnode après
commit, push versionné vers les parents distants, poll de réparation) au lieu
du `mesh.Service` nu. Les vnodes sont répartis en round-robin sur `-machines`
hôtes simulés ; `-latency-ms` est le délai aller injecté sur chaque saut
inter-machine, clients compris. `-machine-slots` borne les tranches de service
concurrentes par machine et `-machine-service-ms` fixe leur coût minimal ;
`-update-seconds` est la cadence du job `Update` pendant la charge.

Dans le chemin causal, `-delegation` règle la reconstruction des ensembles pour
les lectures profondes. Il ne change ni les `record.Location` durables, ni les
ZoneID observées par le scaler, ni l’existence d’un fork HOT canonique. Le
diagnostic de chaque tentative enregistre donc séparément zones du donor, bits
après guard, partitions non vides et partitions équilibrées.

```sh
go run ./tools/benchmark -summaries -machines 2 -nodes 4 -latency-ms 2 \
  -update-seconds 1 -profiles optimistic,normal,adversarial -volumes 10000 \
  -rates 2000,4000 -writers 4 -workers 64 -queue 8192 -join-fraction 0.5 \
  -storage logical-batch -drain 20 -slow-factor 0 -out .local/benchmarks/counters
```

Après la charge, le banc mesure le délai de convergence de chaque racine `@`
vers le nombre de lignes autoritaires, puis compare **chaque préfixe** de
l’arbre dérivé (racine, un caractère, deux, … jusqu’à la feuille) avec les
enregistrements durables lus sur tous les détenteurs : compte exact, métriques à
tolérance flottante, et exactement un owner qui répond. Tout écart classe le run
`bug`. La courbe « fraîcheur » montre les lignes acquittées contre les lignes vues
par les racines ; les RPC `summary-contribute`, `summary-get`, `inventory` et
inter-machines sont comptés séparément. Les colonnes `summary_*` de `samples.csv`
et la section « Compteurs dérivés » du rapport portent ces mesures. L’oracle
utilise les enregistrements durables, pas les ACK : une écriture appliquée après
expiration du client appartient à l’arbre.

L’observation tourne dans sa propre goroutine : un inventaire lent ne retarde
plus la comptabilité des ACK. Sans cela, un `select` équiprobable entre
échantillonnage et événements affamait la boucle dès que l’observation
dépassait l’intervalle, et le débit mesuré devenait celui du harnais.

Résultats : [compteurs sous charge, machines simulées](counters-results.md).

## Scaling : création de vnodes sous charge

`-items-per-vnode N` active une politique qui tient lieu de planificateur et
d’issuer : quand l’observateur voit plus de N lignes vivantes sur un vnode, le
banc ouvre un nouveau vnode sur la machine qui a le plus de places libres
(`-max-vnodes-per-machine`), ou une nouvelle machine tant que
`-max-machines` le permet, et le fait rejoindre le mesh. L’ID du nouveau vnode
est canonique : `J = D xor e_b`, exactement un bit retourné à un fork sûr qui
donne au plus près de la moitié de ses lignes. Aucun suffixe de zone, hash ou
aléa ne participe à l’adresse. Parmi les partitions où chaque côté garde au
moins 20%, le banc préfère le bit sûr le plus superficiel : sauter directement
près du bit 95 épuiserait définitivement la branche (`guard=96`). Le handoff
qui suit déplace la partition exacte définie par ce bit.
Un seul split à la fois ; un donneur n’est pas re-splitté avant d’avoir été
observé après son handoff. Une zone atomique (profil `adversarial`) ne trouve
aucun fork sûr : l’événement est consigné sans spawn.

```sh
go run ./tools/benchmark -summaries -machines 3 -vnodes-per-machine 1 \
  -latency-ms 2 -update-seconds 1 -items-per-vnode 50000 \
  -max-vnodes-per-machine 4 -max-machines 4 -delegation 2000 \
  -profiles optimistic -volumes 200000 -rates 3000 -writers 6 -workers 64 \
  -queue 32768 -join-fraction 0 -storage logical-batch -drain 90 -slow-factor 0 \
  -out .local/benchmarks/scale
```

Le rapport liste chaque spawn (instant, donneur, lignes, fork, part donnée,
machine, durée du join) et la courbe des lignes par vnode montre les handoffs.
`-max-machines 0` retire le plafond explicite : le banc ouvre alors des machines
jusqu’à ce que la pression soit résolue, qu’aucun fork sûr ne reste ou qu’une
ressource physique échoue. Les spawns restent strictement séquentiels.
`INDEXUS_SLOWCALL_TRACE=1` journalise sur stderr tout appel de transport de
plus de trois secondes (type, cible, machine source, sauts) : c’est l’outil qui
a localisé les blocages de join décrits dans les résultats. En mode compteurs
l’observateur lit les lignes par zone dans le cache dérivé en mémoire ; seuls
l’échantillon final et l’audit relisent le disque.
Les machines restent simulées dans un processus : latence, slots concurrents et
temps de service sont injectés, mais CPU et disque physiques sont partagés.
Docker (un conteneur `cmd/node` par machine avec
`--cpus`/`--memory`, transport HTTP, un issuer qui lance des conteneurs) donnerait
une pression de ressources réelle ; c’est l’extension suivante, non couverte ici.
Chaque zone coûte plusieurs pages Bolt : compter environ 20 Ko par ligne sur les
profils diffus, soit plusieurs gigaoctets pour 200 000 lignes ; supprimer les
`node-*.db` après lecture du rapport.

Résultats : [scaling sous charge](scaling-vnodes-results.md) ·
[deadlock logique moving 250k](handoff-logical-deadlock-250k.md).

## Vérification et prochaines dimensions

```sh
go test -race ./internal/benchmark ./tools/benchmark
go vet ./internal/benchmark ./tools/benchmark
```

Les tests courts vérifient la reproductibilité, l’import CSV, les trois profils
synthétiques avec join, le disque plein et l’oracle de corruption. La campagne
manuelle vérifie le véritable CSV. Les scénarios existants de partitions, restart,
réordonnancement et pertes réseau restent dans `internal/mesh`, `internal/cluster`
et `internal/simulation` ; ils ne sont pas simulés artificiellement ici.

Le plafond de volume accepté par le générateur est de 10 millions d’opérations,
256 nœuds, 4 096 workers et 1 million d’arrivées/s. Ces bornes empêchent les
erreurs de configuration ; elles ne constituent pas une capacité annoncée.

Extensions distinctes : transport HTTP/processus séparés, plusieurs vnodes par
hôte avec budget réellement partagé, autoscale/provisioning, read/delete/TTL,
hétérogénéité réseau et replay des fautes. Les ajouter un par un avec un oracle
et une mesure explicites ; ne pas interpréter ce premier banc comme leur validation.

Premiers résultats mesurés : [campagne du 22 septembre 2026](initial-results.md).

Routage et scaling local : [matrice 1/2/4 nœuds](scaling-results.md).

## Requalification locale du 2 novembre 2026

La refonte causale locale a été exercée avec le chemin complet `indexus.Node`,
des bases Bolt synchronisées (`durable-batch`), une latence inter-machine
simulée de 2 ms et des créations automatiques de vnodes sous insertions :

```sh
go run ./tools/benchmark -profiles optimistic,normal -volumes 1800 \
  -rates 20,40,60 -summaries -nodes 2 -machines 2 -latency-ms 2 \
  -items-per-vnode 250 -max-vnodes-per-machine 3 -max-machines 4 \
  -scale-seconds 0.5 -sample 0.5 -writers 4 -workers 16 -queue 1024 \
  -join-fraction 0 -storage durable-batch -drain 45 -quiet-seconds 5 \
  -slow-factor 0 -out .local/benchmarks/autoscale-20261102
```

| Profil | ACK / proposées | Vnodes initial → final | Machines finales | Préfixes vérifiés | Résultat |
| --- | ---: | ---: | ---: | ---: | --- |
| optimistic | 1800 / 1800 | 2 → 8 | 3 | 27848 | pass |
| normal | 1800 / 1800 | 2 → 12 | 4 | 26516 | pass |

Les seize créations terminent leur acquisition. Aucun refus, timeout client,
écart d'audit ou de compteur n'est observé. Ce sont deux exécutions bornées,
pas une preuve générale ni une mesure de capacité horizontale : le
provisionnement et le déclencheur de scaling sont fournis par le banc, le
transport reste en mémoire et les ressources physiques sont partagées.

La qualification a nécessité deux corrections : sélectionner une vague de gel
entière avant d'en retirer les enfants, et conserver la validité historique
d'une activation ACT-1 lorsque sa zone de preuve est transférée à nouveau.
Le test `TestACT1_CompactedZoneProofSurvivesOnwardTransfer` reproduit le second
défaut et vérifie que l'autorité d'écriture reste au successeur courant.
Le hash d'un certificat parcouru est aussi calculé une seule fois pour tous
ses fragments. Cette optimisation seule ne corrigeait pas le blocage ACT-1.

La suite de handoff isolée a ensuite exposé une publication concurrente de
l'activation entre le join et les handlers d'installation. La construction du
dot et de sa preuve est maintenant sérialisée sur le nœud concerné par
`activationMu`, sans coordination globale.
`TestConcurrentActivationPublicationUsesOneRecord` reproduit les publications
multiples et impose une seule publication du premier dot.

Les essais précédents à 6000 opérations et 100/300/600 opérations/s avaient
des refus de file ou des échéances dépassées ; ils ne sont pas requalifiés
par ces deux passes à plus faible charge.

## Mesures ciblées du chemin d'insertion — 2 novembre 2026

Les microbenchmarks reproductibles séparent le stockage, la fermeture des
preuves et leur validation :

```sh
go test ./internal/cluster -run '^$' -bench '^BenchmarkCausalInsert$' -benchtime=1024x -count=2
go test ./internal/causal -run '^$' -bench '^BenchmarkTopology' -benchtime=2048x -count=3
go test ./internal/causal -run '^$' -bench '^BenchmarkZoneTransferHistory$' -benchtime=128x -count=3
```

Sur le même poste M1 Pro, médianes de trois mesures pour les métadonnées :

| Opération | Avant | Après |
| --- | ---: | ---: |
| Préparer la fermeture de 8 certificats | 129 µs | 5 µs |
| Réappliquer le même historique de 8 activations | 93 µs | 58 µs |
| Reconstruire 1024 transferts par zone | 13,0 ms | 1,26 ms |

Le profil CPU du banc durable a identifié le rescan quadratique des transferts.
Un index temporaire du lot supprime ce rescan sans changer l'identité des
conflits. Le tri utilise les digests déjà présents, et un merge entièrement
connu évite la revalidation du graphe. L'encodage du record est effectué une
seule fois avant le verrou Bolt. La nouvelle zone réutilise le snapshot causal
exact, avec copie des maps modifiées pour préserver les rollbacks.

La comparaison du stockage mesure environ 90–106 insertions/s en commits
durables individuels, contre des centaines à quelques milliers en groupant
les commits. Le groupement était déjà le réglage par défaut ; les mesures
durables sont variables et ne prouvent pas un gain global dû au pré-encodage.
`logical-*` est uniquement un contrôle expérimental : synchronisation et
autres coûts de persistance y sont désactivés. Aucun ACK anticipé ni réglage
NoSync n'est ajouté au runtime durable.

Ces gains concernent des opérations isolées. La transmission de la fermeture
complète, la rétention des preuves et le partage du disque entre vnodes restent
des limites ; ces chiffres ne prouvent pas un débit réseau ou un scale linéaire.

Le scénario durable de 3000 insertions, débits offerts 50/100/200 par seconde,
seuil de split 500 et latence simulée 2 ms passe après ces corrections :
3000 ACK, aucun refus ni timeout, 2 → 5 vnodes, 45912 préfixes vérifiés sans
écart et tous les handoffs acquis. La phase d'insertion dure 45,46 s, contre
65,33 s dans une passe antérieure aux corrections d'indexation, avec le même
paramétrage et le même état final. Le p95 observé est de 8,92 s, contre 25,93 s.
Les ordonnancements, le disque partagé et sa variabilité interdisent de lire
cette comparaison comme une capacité stable à 200 insertions/s. La file doit
encore se résorber après la fin des arrivées.

Validation finale de cette passe : `-race -short` passe pour `internal/protocol`,
`internal/causal`, `internal/cluster`, `internal/mesh` et `indexus` ; `go vet`
passe sur ces packages et le banc. Les deux tests d'autoscale de 12000 insertions
à fort débit restent en échec avec une classification `inconclusive`, sans
écart d'audit ni de compteur signalé. La suppression du rescan quadratique
ne requalifie donc pas ces débits extrêmes.


## Pics et observation après la charge

`-post-load-seconds 30` maintient le planificateur de scale et les Update actifs
pendant trente secondes après le dernier résultat d'insertion. Le défaut zéro
conserve le comportement précédent. Cette fenêtre précède l'arrêt de la politique,
la fin des acquisitions et l'audit ; elle ne branche aucun exécuteur cold.
`-quiet-seconds` reste un délai minimal de stabilisation avec maintenance, sans
maintenir à lui seul la politique de scale.

Le JSON rapporte `PostLoadStartSeconds`, `PostLoadEndSeconds` et les nombres de
vnodes ouverts aux deux bornes. Les échantillons annotent `Phase` et `Machines`
(colonnes `phase` et `machines` du CSV). Pendant `post-load`, les migrations et
les résumés continuent, sans nouvelle arrivée client. Le délai
`SummaryConvergedSeconds` inclut cette fenêtre puisque sa vérification finale
intervient ensuite ; les échantillons permettent d'observer une convergence
antérieure, sans confondre cette borne avec la première convergence réelle.

Des débits alternés, par exemple `-rates 400,1600,400,2400,400,1200`, affectent des
fractions égales du nombre d'opérations, pas des durées égales. Un palier lent est
une accalmie relative ; seule la fenêtre `post-load` n'a aucune insertion. Les
données restent présentes : un retour de QPS au repos n'implique pas que la
capacité de stockage nécessaire revienne à sa valeur initiale. La politique de scale chaud
de ce banc surveille les lignes par vnode ; le compactage froid n'est pas exécuté
par ce banc ni par le runtime causal.


La campagne locale `outputs/indexus-storms-2026-11-02` contient deux datasets de
120 000 insertions : 1 024 zones répétées dans seize collections, puis une
collection avec un point chaud atomique et mobile. Le plus gros groupe atomique
contient 72 012 lignes. L'oracle de conservation porte sur toutes les données
acquittées ; l'audit des préfixes conserve ses seuils numériques précédents.
Le premier run adversarial a révélé la dérive flottante documentée dans
`docs/protocol/aggregation-verification.md` ; son résultat en échec reste conservé.

La même passe stabilise l'ordre d'export des ZoneTransfers : après l'opération et
l'adresse XOR, le tri départage collection et chemin. Des zones de collections
différentes ou un parent et son enfant peuvent partager cette adresse. Sans ce
départage, l'ordre des maps rendait intermittente la comparaison avant/après un
merge refusé ; cela ne démontrait pas une mutation partielle de la réplique.
Le test de non-mutation et le test d'ordre canonique passent chacun sur cent
rejeux avec le détecteur de courses.

Résultats de cette campagne (un run par cas, plus le rejeu corrigé) :

| Cas | ACK | p95 total | p95 traitement | Vnodes au début/à la fin de la fenêtre sans insertion |
| --- | ---: | ---: | ---: | ---: |
| Équilibré, 120k | 120 000 | 1 375 ms | 108 ms | 8 → 8 |
| Atomique/mobile, 120k corrigé | 120 000 | 54 ms | 48 ms | 4 → 4 |

Les audits couvrent respectivement 16 014 et 15 303 préfixes, sans écart sur les
runs qualifiés. Les quatre disques du rejeu adversarial ont été rouverts :
120 000 payloads exacts, aucun doublon autoritaire, somme entière 7 199 940 000.
Le premier run adversarial reste classé `bug` pour sa dérive flottante.

L'équilibré termine avec un coefficient de variation des lignes de 9,28 %.
Dans l'adversarial, la plus grosse zone indivisible contient 72 012 lignes
(60,01 % du total) ; le vnode le plus chargé en conserve 74 951 (62,46 %).
Ce déséquilibre de stockage est donc largement intrinsèque au jeu de clés,
pas une mesure du débit instantané d'écriture. La politique refuse les forks
sans partage sûr suffisant au lieu d'ouvrir un vnode à chaque dépassement.
Le core ne retire aucun vnode pendant le repos : l'exécuteur cold reste absent.

Une étude séparée du dépôt `protocol-sim` utilise 4 660 zones à inventaire fixe,
une chaleur mobile, trois cycles et `Cluster.Topology=nil` pendant toutes les
décisions. Les plateaux hauts finissent à 208/198/196 peers ; chaque plateau bas
finit à 6, avec zéro zone mal placée et zéro handoff en attente. La borne simple
de pression d'écriture au repos vaut 4 : elle ne prouve pas l'optimalité XOR.
Le pic observé est 215 peers et les retraits cumulés 792. Le trafic logique
modélisé est 95,1 Mo pour un inventaire de 5,38 Mo sur les trois cycles ; le wire
et ses preuves ne sont pas comptés. Six peers restent répartis sur six hôtes à
la fin : réduire les vnodes ne suffit pas à réaliser le packing physique.

Le scénario standard du simulateur a aussi été conservé : `GROW_ZONES=0` ne
supprime pas les ajouts de bytes aux zones existantes dans `Workload.grow()`.
Son nombre de vnodes au repos augmente 44 → 62 → 79 avec les bytes persistants.
Cette expérience ne doit pas être interprétée comme un cycle à stockage constant.
Le driver séparé à inventaire fixe ne modifie pas le code du simulateur.
Les résultats du modèle ne branchent ni REMOVE ni les barrières de retrait dans
le core durable. Les garanties géométriques contre la capture de zones restent
conditionnées à la connaissance pertinente du voisinage.
