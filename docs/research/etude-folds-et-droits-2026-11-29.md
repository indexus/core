# Étude du 29 novembre 2026 — folds après la charge, test de délégation, critique du code

Lecture de Core `5456a2c` et de la transmission de Codex du 29 novembre, puis
corrections sur la branche `claude/etude-folds-droits-1129`. Les sections 1 à 3
décrivent l'état de `5456a2c` ; la section 4 dit ce que la branche change.
**Vérifié** désigne un fait lu dans le code ou obtenu en lançant les tests
ici. **Déduit** désigne une interprétation. **Supposé** désigne une
proposition à valider.

## 1. Pourquoi l'audit expire à partir de 32k

### Constat

**Vérifié dans le code.** Un vnode devient éligible au fold automatique quand
son débit d'écritures reçues est resté sous 10/s pendant `CoolFor`
(`indexus/compaction.go`, `meshScheduleCompaction`). `CoolFor` vaut 2 minutes
par défaut. La configuration du nœud ne renseigne jamais `Config.Cold`
(`internal/app/node/config.go` ne le lit pas, l'agent du banc ne passe que le
booléen `compaction`). Tous les bancs tournent donc avec 2 min, 10/s, une
tentative toutes les 5 s et 90 s de délai par tentative.

**Vérifié dans le harnais.** Après la charge, `ops/experiment/aws/scenarios.sh`
dort `tail + 30` secondes (55 s au 32k), attend trois relevés calmes espacés de
10 s, puis lance l'audit avec `AUDIT_SECONDS` (100 s au 32k).

**Déduit.** L'audit occupe donc à peu près la fenêtre de 85 s à 185 s après la
fin de la charge. Or tous les vnodes cessent de recevoir des écritures au même
instant, donc tous deviennent éligibles au même instant, 120 s après. La
première vague de folds tombe au milieu de l'audit par construction.

Les horodatages de Codex concordent à quelques secondes près. Le dernier
relevé `t=471` est daté de 18:34:33 UTC, donc `t=0` vaut 18:26:42. Le premier
fold automatique est journalisé à 18:33:17, soit `t=395`. La charge dure 270 s
(quatre paliers de 45 s, trois rampes de 30 s) : 270 + 120 = 390, plus un tick
de maintenance. Je n'ai pas pu lire `live.jsonl` pour confirmer que `t=0` est
bien le début de la charge.

**Déduit.** Cela explique aussi pourquoi les bancs 8k sont verts et pas les
suivants. À 8k, l'audit couvre 908 000 zones sur 102 vnodes et se termine
avant la 120ᵉ seconde. À 32k il couvre 3,99 M de zones sur 197 vnodes et
déborde. Allonger l'audit à 240 s ne peut pas aider : il attend alors au
milieu de la contraction. Prédiction vérifiable : un 8k dont l'audit serait
retardé de 60 s deviendrait rouge.

Ce n'est ni un défaut de conservation ni un transfert bloqué. Le banc déclare
le réseau stabilisé alors qu'une phase de contraction programmée n'a pas
commencé.

### La contraction elle-même est une cascade synchronisée

**Vérifié dans le code.**

- Le compteur de fraîcheur (`coolMeter`) n'est remis à zéro qu'à l'activation
  de la compaction et à la fin du join (`SetJoining`). Recevoir un fold ne le
  remet pas à zéro.
- Le survivant libère son pin au témoin de retrait
  (`Store.WitnessColdRetirement`). Il redevient donc candidat dès le tick
  suivant, 5 s plus tard, pour se replier dans son nouveau voisin.
- Un fold est borné par 45 % de la capacité disque du survivant et par
  `ItemsLimit / 2` items. Rien ne tient compte du débit d'écriture ou du CPU
  qui avaient déclenché les splits (`SCALING_WRITES=50` au 32k).

**Déduit.** Après deux minutes de silence, le réseau se replie niveau par
niveau jusqu'à la borne en items, sans nouvelle observation entre deux
niveaux. Au 32k : 197 vnodes pour 3,99 M d'items, borne à 250 000 items par
survivant, donc un repli vers 16 à 32 vnodes en trois niveaux environ.
Chaque niveau déplace environ la moitié des données ; l'ordre de grandeur est
d'une à deux fois le corpus recopié après la charge. Les 84 démarrages de
folds en 133 s sont compatibles avec un premier niveau (197 / 2).

Si la charge revient dans les minutes qui suivent, tout doit être redivisé, et
chaque split est un transfert. C'est le comportement que la consigne « qui ne
diverge pas et ne s'emballe pas » cherche à éviter.

### Propositions

**Supposé, par ordre de coût croissant.**

1. **Séparer deux verdicts dans le banc.** D'abord la conservation : après la
   vidange, suspendre les nouveaux folds, laisser finir les mouvements engagés,
   auditer. `Node.DisableCausalCompaction` existe déjà et n'est appelée que par
   des tests ; il manque un point d'entrée dans l'agent. Ensuite la
   contraction : réactiver, attendre le repos, auditer à nouveau, et publier la
   durée et le volume recopié. C'est l'expérience discriminante proposée par
   Codex, avec la raison pour laquelle elle doit réussir.
2. **Amortir la cascade.** Remettre à zéro le compteur de fraîcheur du
   survivant quand il témoigne d'un retrait. Chaque niveau exige alors une
   nouvelle fenêtre d'observation, et un retour de charge n'annule qu'un
   niveau. Le changement tient en trois lignes dans `Node.MeshData`. Il
   ralentit la libération des machines ; à valider en simulation d'abord.
3. **Borner le fold par ce qui a causé le split.** Un fold dont le survivant
   dépasserait la moitié du seuil d'écriture au dernier débit soutenu observé
   sera redivisé au retour de la charge. Garder par vnode le dernier débit
   soutenu et le comparer comme on compare déjà les items.
4. **Désynchroniser.** Tous les vnodes partagent la même origine de temps. Une
   phase dérivée de l'adresse du vnode étalerait les départs sans constante
   globale.

## 2. Test intermittent `TestDerivedReadsFollowOffPlacementNativeDelegation`

**Vérifié.** Sur `5456a2c`, Linux amd64, 2 cœurs : 40 passes normales, 300
passes sous `-race`, puis 600 passes en six processus concurrents à
`GOMAXPROCS=1`. Aucune panne. En retirant le `Sync` qui précède le second
join, 20 passes sur 20 réussissent encore.

**Vérifié.** La disposition est déterministe : après les deux joins, le store
attendu détient un seul droit natif sur la moitié `0…`, la racine `11…` et le
troisième vnode `10…`. `Join` ne rend la main qu'une fois sa cellule couverte
par des droits natifs.

**Inconnu.** Je n'ai pas reproduit le « zéro droit ». La panne a été vue sur
`82e94e1`, antérieur à l'historique public, que je ne peux pas lire. Le
commentaire du test (« The second join must plan against the first member's
activation ») décrit un correctif, mais le retirer ne fait pas échouer le test
ici ; ce n'est donc pas lui qui protège aujourd'hui.

**Supposé.** Pour trancher, lancer sur le Mac, où l'objet `82e94e1` existe :
`go test ./indexus -run TestDerivedReadsFollowOffPlacementNativeDelegation -count=500`
sur `82e94e1` puis sur `5456a2c`. Si seul l'ancien échoue, le défaut a été
corrigé avant la publication. Si aucun n'échoue, la panne dépendait de la
charge du préflight, et le test devrait afficher les droits des trois stores
quand il échoue.

## 3. Critique du code

### Ce que mesure la cible des 51 000 lignes

**Vérifié.** Les 53 654 lignes Go hors tests incluent environ 9 500 lignes qui
ne sont pas le nœud : `cmd/experiment` (4 045), `tools` (1 985),
`scripts` (1 937), `internal/prep` (1 024, importé seulement par `tools`),
`internal/testkit` et `internal/testoracle` (452), `ops` (75). Le noyau à
maintenir et à prouver pèse environ 44 000 lignes, dont 11 897 dans
`internal/storage` et 6 433 dans `internal/mesh`.

**Supposé.** Suivre deux compteurs séparés. Sinon, raccourcir le générateur
fait baisser le chiffre sans simplifier ce qui porte la sûreté.

### Fonctions longues et profondes

**Vérifié, comptage AST.** Les deux pires sont dans le banc : `agent`
(628 lignes) et `load` (460 lignes, six niveaux) dans `cmd/experiment`. Dans
le noyau, les plus profondes sont `Tx.commit` (`internal/storage/records.go`,
cinq niveaux), `normalizeReadDelegations` (cinq), `CopyBudget.reserveFile`,
`Service.handoffLocked`, `Service.copyAndMirror` et `Service.queryPages`
(quatre). Les plus longues sont `Store.installZonesTx` (110),
`Store.writeBulkRows` (101), `Store.ReadDirectRecords` (97) et
`Service.cutoverLot` (95).

**Supposé.** `Tx.commit` est le premier candidat du noyau : c'est le chemin de
toute écriture et la fonction la plus imbriquée du stockage.

### Code sans appelant en production

**Vérifié par nom d'identifiant, donc borne basse.** 38 fonctions, 382 lignes,
ne sont référencées par aucun fichier hors tests. Les principales :

- `wire.DecodeRecords` (85 lignes) : le décodeur Go d'un format que seul le
  SDK lit. À garder s'il sert de référence inter-langages, mais alors dans un
  fichier de test.
- `algebra.Space` : `EncodeLocation`, `DecodeLocation`, `CellOf`, `Box`,
  `OrderedAxis`, `RoundRobin`, `ChildRank` (environ 130 lignes). C'est la
  description mathématique de collection, pas encore branchée. À conserver,
  mais à signaler comme non câblée.
- `Store.InventoryRegion`, `View.AddedSince`, `Store.EmitZoneTransfers`,
  `Store.FreezeZones`, `Service.QueryPrefix`, `Node.OwnershipStats`,
  `Controller.PostScale`, `Controller.RecordInsert` : restes d'anciens chemins
  gardés en vie par leurs tests.
- `Node.GetLocalChildrenContext` et `Kind.Invertible` n'ont aucun appelant,
  tests compris.

### Points de détail

- **Vérifié.** Le compteur de fraîcheur compte toute requête `write` qui entre
  dans `Node.MeshData`, avant de savoir si le vnode l'applique ou la relaie.
  Un vnode d'entrée qui ne fait que relayer reste « chaud » et ne se replie
  jamais ; un vnode très lu mais peu écrit se replie.
- **Vérifié.** Les types de requête mélangent constantes (`KindColdPin`…) et
  littéraux (`"write"`, `"handoff"`, `"directory"`).
- **Vérifié.** `go build ./...` et `go vet ./...` passent sans remarque.

## 4. Ce que la branche change

### Folds

- **Nouvelle fenêtre pour le survivant.** Un vnode qui témoigne d'un retrait
  remet son compteur de fraîcheur à zéro (`Node.MeshData`). Chaque cellule
  était froide seule ; leur somme n'a pas été observée. Sans cela, une chaîne
  de folds construit un vnode au-dessus du débit qui le redivise. Avec la
  nouvelle fenêtre, deux cellules sous 10/s donnent un survivant sous 20/s,
  qui est remesuré avant le niveau suivant : la proposition 3 de la section 1
  est couverte tant que le double du débit froid reste sous le seuil de split.
- **Écritures appliquées seulement.** Le compteur ne compte plus les écritures
  relayées.
- **Suspension des nouveaux folds.** `Node.HoldColdFolds` retient les départs
  sans toucher aux folds déjà enregistrés. Le nœud l'expose sur
  `/debug/folds`, servi seulement quand `INDEXUS_EXPERIMENT_FOLDS=1` (l'agent
  du banc le pose). `experiment folds hold|release MONITORS_FILE` l'applique à
  une flotte et échoue si un vnode ne confirme pas.
- **Banc AWS.** `phase` suspend les folds à la fin de la charge et juste avant
  l'audit, les relâche après, puis suit la contraction dans `contraction.log`
  si `CONTRACTION_MAX` est positif. `AUDIT_HOLD_FOLDS=0` rétablit l'ancien
  déroulement.

**Vérifié, tests.** `TestCOLD2_SurvivorStartsNewCoolWindow` et
`TestCOLD2_RelayedWriteDoesNotHeatIngress` échouent sans le changement et
passent avec. `TestHeldColdFoldsSchedulesNoNewFold`, les tests du point
d'entrée et de la commande passent.

**Vérifié, quatre processus réels en local, sans charge.**

| Instant | Observation |
| --- | --- |
| 0 à 170 s, folds suspendus | aucun démarrage de fold, alors que la fenêtre de 120 s est dépassée |
| relâche + 10 s | deux folds démarrent à la même seconde (premier niveau) |
| premier niveau + 129 s | le survivant se replie à son tour (second niveau) |
| fin | recensement à zéro mouvement |

Avant le changement, le second niveau partait 5 s après le premier.

**Non vérifié.** Le script `scenarios.sh` modifié passe `bash -n` et les tests
Python du harnais, mais n'a tourné sur aucune flotte AWS. La prédiction sur le
8k retardé et le verdict du 32k sous suspension restent à mesurer.

### Nettoyage

**Vérifié.** Plus aucune fonction du nœud n'atteint cinq niveaux
d'imbrication : `Tx.commit` et `normalizeReadDelegations` passent de cinq à
deux, `SetsBlock.Entries` de cinq à trois ; aucune fonction extraite ne
dépasse trois. Les fonctions restantes à cinq niveaux
ou plus sont dans le banc, les outils et les scripts.

**Vérifié.** Dix symboles sortent du code de production : `Store.InventoryRegion`,
`Trie.Extract` et ses deux helpers, `Kind.Invertible`, `Controller.RecordInsert`
et `RoutingSnapshot.ViewDigest` sont supprimés avec leurs tests orphelins ;
`Abelian.IsEmpty`, `Store.HandoffGrain`, `Store.DirectRecords`,
`Server.decidePlacement` et `Node.OwnershipStats` passent dans des fichiers de
test. Bilan : 104 lignes de moins hors tests, 154 de moins dans les tests.

**Gardé.** Dix-neuf candidats restent, presque tous parce que des tests d'un
autre paquet les appellent (`DecodeRecords`, `EncodeSetsBlock`, `FreezeZones`,
`EmitZoneTransfers`, `QueryPrefix`…). Les retirer demande de réécrire ces
tests sur le chemin de production, ce qui change ce qu'ils couvrent.
`Node.OwnershipStats` était une méthode exportée du paquet public `indexus` :
un module externe qui l'appellerait ne compile plus.

**Non fait, volontairement.**

- Les littéraux `"write"`, `"handoff"`, `"install-zone"` (environ 250
  occurrences) ne sont pas remplacés par des constantes : la règle du dépôt
  interdit les renommages en masse.
- `CopyBudget.reserveFile` et `Service.handoffLocked` (quatre niveaux) ne sont
  pas touchées : c'est la logique d'admission que les bancs en cours règlent.
- Les folds partent toujours tous au même instant (proposition 4).

### Taille face aux budgets du dépôt

**Vérifié.** Le dépôt a déjà des budgets par couche
(`.agents/skills/indexus-layers/references/budgets.tsv`). C'est le bon
instrument, plutôt qu'un total de 51 000 lignes.

| Couche | Lignes hors tests | Cible |
| --- | ---: | ---: |
| `internal/storage` | 11 880 | 4 500 |
| `internal/mesh` | 6 433 | 3 500 |
| `internal/zonelog` | 4 303 | 1 600 |
| `internal/adapter` | 4 596 | 2 800 |
| `cmd` | 4 340 | 500 |
| `indexus` | 3 456 | 2 500 |
| `internal/tree` | 1 635 | 1 500 |
| `internal/app` | 1 515 | 1 000 |

Le total hors tests passe de 53 654 à 53 717 lignes : la suspension des folds
et son outillage ajoutent plus que le nettoyage ne retire.

## 5. Deuxième série : banc à part, taille du nœud, allocations

### Le banc est à part

Le harnais Go quitte `cmd/` pour `ops/experiment/cmd/experiment`, à côté de
ses scripts. `cmd/` ne contient plus que les binaires livrés : `node`,
`issuer`, `provisioner` (203 lignes). Le test des frontières refuse qu'un
paquet du nœud importe le banc. `run.sh` construit encore un ancien checkout
du chargeur depuis son ancien chemin. Les chemins cités dans les rapports
datés de `docs/benchmarks` ne sont pas réécrits.

### Taille du cœur du nœud

`bash .agents/skills/indexus-audit/scripts/node-lines.sh` compte les paquets
de ce module liés dans le binaire `cmd/node`, fichiers hors tests.

| Ensemble | Lignes |
| --- | ---: |
| Cœur du nœud | 42 852, dont 34 852 de code (ni vides, ni commentaires) |
| Harnais Go du banc (`ops`) | 4 205 |
| Outils et scripts Go | 3 917 |
| Tests | 69 435 |

Dans le cœur : `internal/storage` 11 880 lignes, `internal/mesh` 6 433,
`internal/zonelog` 4 303, `indexus` 3 456, `internal/summary` 2 895.

### Syntaxe

`go fix ./...` (chaîne Go 1.26) applique les formes actuelles partout :
boucles sur un entier, `WaitGroup.Go`, `strings.SplitSeq`, `slices.Contains`,
`maps.Copy`, `min` et `max`. 170 fichiers, 125 lignes de moins, en un commit
mécanique. Une branche en conflit avec lui relance la même commande.
`gofmt -s` ne trouvait rien à simplifier.

### Allocations et opérations

Profils pris sur les bancs existants, médiane de cinq passes, 2 cœurs.

| Banc | Temps | Octets alloués | Allocations |
| --- | --- | --- | --- |
| Écriture acquittée d'un record de 1 Kio (`BenchmarkApplyRecord`) | 115 → 99 µs | 66,5 → 53,5 Ko | 342 → 313 |
| Insertion, même zone (`BenchmarkInsertCost`) | 76,7 → 67,9 µs | 35,8 → 30,2 Ko | 334 → 301 |
| Moteur, lot de 1 (`zonelog BenchmarkApply`) | 168 → 158 µs | 2 122 → 1 106 o | 22 → 15 |
| Moteur, lot de 256 | 9,6 → 8,5 µs | 6 094 → 3 872 o | 19 → 18 |
| Lecture directe d'une adresse (`BenchmarkPointRead/direct`) | 2,94 → 2,63 µs | 2 000 → 1 856 o | 39 → 30 |

Ce qui a changé :

- **Tampon du commit de groupe.** `zonelog` repartait d'un tampon vide à
  chaque groupe et le faisait grossir par doublements. Il garde maintenant
  celui du groupe précédent, borné à 1 Mio.
- **Une version par transaction d'écriture.** Sous `writeMu`, aucun autre
  commit n'est possible ; pourtant chaque lecture ponctuelle épinglait puis
  relâchait sa propre version, environ quatorze fois par record écrit.
  L'écrivain en épingle une pour toute la transaction. L'ingestion en masse
  garde la lecture sur le magasin vivant.
- **Ligne d'historique.** Le record était encodé en JSON une fois pour son
  empreinte et une seconde fois dans la mutation d'historique. La ligne
  recopie l'encodage déjà fait ; un test la tient égale, octet pour octet, à
  `json.Marshal` de la mutation.
- **Tampons des trames de valeurs.** Réutilisés une fois écrits.
- **Identifiant de zone.** `ZoneID` décodait deux tranches et en assemblait
  une troisième, trois fois par lecture directe. Il se calcule sur place, sans
  allocation ; un test le tient égal à `MergeEncodings` pour toutes les
  longueurs de location.

Ce que les profils montrent encore, non traité :

- **Chaque écriture est stockée deux fois.** Le record va dans sa ligne et,
  entier, dans la mutation d'historique que le miroir des transferts rejoue.
  Une mutation qui ne garderait que la séquence et l'identifiant, le miroir
  relisant le record courant, diviserait presque par deux les octets écrits.
  C'est un changement de protocole de rattrapage, à concevoir à part.
- **Copie défensive dans `zonelog.mutation`.** Le moteur recopie le payload
  que `storage` vient d'allouer pour lui (7,6 % des octets alloués). L'éviter
  demande un contrat de propriété sur `zonelog.Record`.
- **JSON par réflexion.** `encoding/json` prend environ 10 % du temps d'une
  écriture. L'empreinte des reçus est définie sur ces octets, donc un encodeur
  écrit à la main devrait les reproduire exactement.
- **Lecture directe.** Un `context.WithTimeout` de 30 s par lecture coûte
  quatre allocations ; le parcours `ScanWith` en coûte une dizaine pour un
  seul record.

### Nettoyage, suite

Trois enveloppes de plus appelées seulement par des tests sont retirées, leurs
tests appelant la fonction de production : `wire.EncodeSetsBlock`,
`Controller.PostScale`, `ZoneKey.IsAncestorOf`. Gardées, avec leur raison :
`Store.ZoneChildren` et `Store.ZoneTotal` (les retirer laisse
`zonelog.Store.Children` et `Total` sans appelant de production : changement
plus large), `Service.QueryPrefix` (seule lecture complète sans budget, les
variantes changeraient ce que douze tests couvrent), `View.AddedSince`
(logique propre, utilisée par un modèle de test). `tree.Covers` n'a plus
d'appelant de production ; il sert d'oracle à un test de `internal/protocol`.

## 6. Limites

- Aucune lecture des journaux bruts du 32k : l'accès au dossier a été refusé
  dans cette session. Le calage temporel de la section 1 repose sur les
  horodatages cités par Codex.
- Aucune recherche de code mort par graphe d'appels : l'outil `deadcode` n'a
  pas pu être lancé ici. Le relevé par nom sous-estime.
- Les gains de la section 5 sont des microbancs sur 2 cœurs. Leur effet sur le
  débit et le p99 d'une flotte n'est pas mesuré.
- Le harnais déplacé et `run.sh` modifié n'ont tourné sur aucune flotte AWS.
- Le changement de fenêtre ralentit la libération des machines : un niveau
  toutes les deux minutes au lieu d'un toutes les cinq secondes. Son effet sur
  une flotte chargée n'est pas mesuré.
