# Étude du 29 novembre 2026 — folds après la charge, test de délégation, critique du code

Lecture de Core `5456a2c` et de la transmission de Codex du 29 novembre. Aucun
code de production n'est modifié sur cette branche. **Vérifié** désigne un fait
lu dans le code ou obtenu en lançant les tests ici. **Déduit** désigne une
interprétation. **Supposé** désigne une proposition à valider.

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

## 4. Ce que je n'ai pas fait

- Aucune lecture des journaux bruts du 32k : l'accès au dossier a été refusé
  dans cette session. Le calage temporel de la section 1 repose sur les
  horodatages cités par Codex.
- Aucune recherche de code mort par graphe d'appels : l'outil `deadcode` n'a
  pas pu être lancé ici. Le relevé par nom sous-estime.
- Aucun changement de comportement. Les propositions 2 à 4 touchent
  l'élasticité et demandent une simulation avant tout essai AWS.
