# Scaling sous charge : création de vnodes, machines simulées — 22 septembre 2026

Banc `tools/benchmark -summaries` avec la politique de scaling du banc : 3 ou 4
machines simulées, un vnode par machine au départ, latence 2 ms par saut
inter-machine, 3 000 insertions/s offertes, `logical-batch`, capacité 2 Go par
vnode, délégation 2 000, `Update` toutes les secondes. Un vnode est ajouté quand
un vnode dépasse la limite de lignes observée ; son ID reprend les bits du
donneur jusqu’au fork qui donne environ la moitié de ses lignes. Mac
darwin/arm64, 8 cœurs, un seul disque partagé par toutes les bases Bolt.
Docker n’était pas disponible ; les machines sont simulées dans le processus.

## Résultats

| Run | Machines → vnodes | Lignes | ACK/s | Refus file | Préfixes vérifiés | Écarts | Joins |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| normal, limite 50 k | 3 → 5 | 200 000 | 2 752 | 0 | 701 525 | 0 | 10 s, 101 s |
| optimistic, limite 50 k | 3 → 5 | 200 000 | 1 411 | 27 395 | 748 700 | 0 | 49 s, 72 s |
| optimistic, limite 50 k (trace) | 3 → 5 | 200 000 | 2 632 | 6 321 | — | 0 | 12 s, 6 s |
| adversarial, limite 20 k | 3 → 6 | 100 000 | 3 000 | 0 | 43 586 | 0 | 0–1 s ×3, 20 refus de split |
| optimistic, limite 40 k | 4 → 7 | 300 000 | 790 | 46 802 | 955 255 | 0 | 42 s, 58 s, 91 s |

Aucune perte et aucun écart de compteur sur aucun run : après convergence,
chaque préfixe de l’arbre dérivé (jusqu’à 955 255 clés) égale la somme des
enregistrements durables lus sur tous les vnodes, y compris les régions
déplacées pendant la charge. La racine converge en moins d’une seconde après la
dernière écriture quand aucun join n’est en cours à ce moment-là.

Le profil `adversarial` concentre 90 % des écritures sur une zone atomique : le
scaler la détecte au-dessus de la limite mais `BestLoadSplitFork` ne trouve
aucun fork sûr (20 événements consignés), et seuls les quelques centaines de
lignes de la queue diffuse sont déplacées. Le débit reste à 3 000 ACK/s, p95
4,9 ms : c’est le comportement voulu, une zone atomique ne se scale pas
horizontalement.

Les deux runs `optimistic` 200 k ont le même code : 12 s / 6 s de join dans la
première mesure, 49 s / 72 s dans la seconde, deux heures de saturation CPU plus
tard. Neuf vnodes sur huit cœurs à 3 000 écritures/s (4 machines) saturent la
machine de test. Ces durées sont donc des fourchettes sur ce portable, pas des
propriétés du protocole.

## Ce que le banc a révélé et corrigé dans le handoff

Avant cette campagne, le join d’un vnode saturé à 25 000 zones durait 144 à
245 s et figeait toutes les écritures du mesh pendant la plus grande partie.

| Cause | Mesure avant | Correction | Mesure après |
| --- | ---: | --- | ---: |
| Écriture pré-routée par la vue XOR pendant le handoff : rebond entre donneur et receveur jusqu’à 64 sauts | 64 writes bloqués 5,7 s (10 k lignes) | `Handle` applique sur autorité durable ou suit la chaîne d’autorité ; `AppliedLocally` marque l’applicateur | pire write 66 ms |
| Un RPC et une transaction par zone modifiée dans le miroir | join 144 s | lots de 512 zones par requête et par transaction | — |
| `causalWritable` par zone reconstruisait une vue isolée et faisait osciller le cache mono-emplacement | inventaire de région 29–39 s pour 11–14 k zones | snapshot résolu une fois par transaction, membership et placement en cache | 0,4–2 s |
| Snapshots du transfert embarqués dans le blob d’état causal | gel 7–11 s, `complete` 6–8 s, cache reconstruit à chaque changement | bucket dédié par opération, chargé à la demande | gel 0,6–1,5 s |
| Capture tiède dans la transaction d’écriture | capture 6,5 s sous verrou | scan en lecture, intention seule persistée | 1,2–3,7 s sans verrou |
| GC des octets transférés d’un seul bloc, sur le chemin critique du join | `complete` 3–5 s sous verrou avant l’activation | lots de 1 000 zones, asynchrone, reprenable au `Resume` | hors chemin critique |
| Donneurs traités séquentiellement : la région du premier reste sans writer jusqu’au dernier | 19–28 s sans aucun ACK par join | tous les donneurs sont tiédis d’abord, puis complétés en parallèle | 4 s sans ACK (meilleur run) |
| Refus de gel dès qu’un retard subsiste | jamais de gel sous charge continue, `RhoDiverged` en boucle | gel si le retard ne croît plus et reste < ½ région, ou < 256 mutations | — |

Deux tentatives ont été retirées après mesure : un pré-contrôle d’autorité dans
une transaction de lecture avant chaque écriture (les lecteurs permanents
bloquent la croissance du fichier Bolt : `complete` 43 s), et un refus rapide
depuis le cache mémoire (les clients réessaient toutes les 5 ms, 1,12 M appels
d’écriture pour 200 k lignes, le handoff lui-même est affamé). Le blocage sur le
verrou joue un rôle de contre-pression qu’un refus immédiat supprime.

## Validation des éléments du protocole

**Pas de vol de zone (HOT-1).** Le protocole définit un split sûr comme un fork
à un bit `b ≥ g(D) = 1 + max LCP(D, U)` : le nouveau vnode partage alors plus de
bits avec le donneur que tout autre vnode, sa cellule XOR est contenue dans
celle du donneur, et `ValidatePlan` le prouve sur tout l’espace de clés
(`ErrExternalSteal` sinon ; invariant `PROVED`, `TestHOT1_NoExternalSteal`,
exhaustif 8 bits et fuzz). Les écritures n’entrent pas dans cette propriété :
elle est géométrique. La première version du scaler du banc l’ignorait : il
prenait le fork qui donne le plus près de la moitié des lignes sans la garde,
d’où le second join de `normal` (fork 13 sous une garde de 18) qui a capté 61 k
lignes dont une partie chez un vnode non donneur. Le scaler passe maintenant par
`Guard` + `ForkID` + `ValidatePlan`, consigne le bit de garde et mesure, une fois
tous les vnodes réobservés après le join, les lignes perdues par chaque vnode :
`TestSplitIDRespectsGuardAndValidatesPlan` (géométrie) et
`TestScalingSpawnsAreDonorOnly` (run réel à 4 000 écritures/s) exigent zéro ligne
volée et un donneur allégé. Sur le run `normal` 200 k rejoué : garde 1, fork 17,
0 ligne volée, distribution finale 20 / 30 / 20 / 30 %.

**Le split allège le donneur.** `BestLoadSplitFork` choisit parmi les forks
sûrs celui qui donne au plus près de la moitié des lignes observées ; le plan
validé rapporte les lignes déplacées (`DonateRows`), et la mesure après join
(`DonorLostRows`) confirme la décharge. Sous écritures continues le donneur
continue de croître pendant le join : il ne revient pas à la moitié exacte.

**Zone atomique (HOT-2).** Si aucun fork sûr ne réduit la pression, pas de
spawn ni de réservation : le profil `adversarial` montre 20 refus consignés et
un débit intact.

**Stratégies à froid : non câblées.** `PlanSkeletonRefine`, `PlanSkeletonMerge`
(W1) et `PlanBalloon` renvoient `ErrNotWired` (`EXP-1`, `experimental.go`) et
l’autoscale ne les appelle pas ; le `REMOVE` logique est désactivé, donc aucun
retrait de vnode ni fusion ne ramène la topologie vers un état plus compact
quand la charge retombe. La convergence à froid vers la « topologie idéale »
n’existe donc pas aujourd’hui : seul `Rebalance` (maintenance) ramène
l’autorité vers l’owner XOR courant après les ADD. C’est un chantier séparé,
avec sa propre barrière régionale pour le retrait.

**Distribution.** Avec des IDs de départ régulièrement espacés et des données
diffuses, chaque vnode reçoit sa part ; un split sûr coupe le donneur en deux
et ne touche pas les autres, d’où des paliers 1/3, 1/6, … plutôt qu’un
rééquilibrage global. Un placement XOR avec peu de vnodes est grossier : c’est
la conséquence de HOT-1, qui interdit justement de reprendre des clés ailleurs.

## Durée d’un join

Le join mesuré va de la décision de spawn à l’activation : ouverture de la base,
handoff par donneur (copie tiède + miroir des écritures qui continuent, gel,
rattrapage final, stage et install chez le receveur, certificat, GC), puis
activation quand toute la cellule est installée. Il est proportionnel au nombre
de zones déplacées (plusieurs pages Bolt chacune) et dépend de l’écart entre la
vitesse du miroir et le débit entrant dans la région. À code identique et
paramètres identiques, le même join a duré 12 s, 28 s, 49 s puis 191 s au fil
de la session : le portable, saturé depuis des heures (huit cœurs partagés par
tous les vnodes, le générateur et l’observateur, un seul SSD, ralentissement
thermique), n’est pas un instrument pour des durées absolues. Les conclusions
retenues sont celles qui ne dépendent pas de la vitesse : conservation, exactitude
des compteurs, absence de vol, join borné, et gains relatifs mesurés dos à dos
dans la même fenêtre.

## ACT-1 révisé : activation dès le premier grant installé

Constat de départ : entre l’émission du certificat par un donneur et
l’activation du receveur, la région émise n’a aucun writer, et l’activation
attendait la couverture complète de la cellule. Avec plusieurs donneurs, la
première région émise attendait donc l’install de la dernière.

Changement : ACT-1 exige désormais une preuve d’au moins un grant installé qui
touche la cellule (chaque grant de la preuve doit la toucher), plus la
couverture complète. `Join` publie l’activation dès le premier install et
continue d’acquérir le reste ; `Rebalance` reprend ce qui manque. Une écriture
qui atteint le vnode actif pour une région qu’il ne détient pas encore suit la
chaîne d’autorité durable jusqu’à son détenteur, qui n’est pas encore gelé ou
l’a déjà cédée. La vue mise en cache par le nœud est rafraîchie à l’activation
(`Service.Activated`), sinon les écritures appliquées pendant la fin du join
propageaient leurs résumés avec une vue antérieure au join.

Mesure en processus (`internal/mesh`, 3 vnodes, receveur à deux donneurs : une
région légère de 300 lignes et une région lourde de 8 000 lignes, sondes
d’écriture toutes les 2 ms sur la région légère adressées au receveur) :

| Variante | Durée du join | Premier ACK du receveur sur la région légère | Servie avant la fin du join |
| --- | ---: | ---: | ---: |
| avant (couverture complète) | 2,50 s | 2,48 s | 0,02 s |
| après (premier grant) | 4,22 s | 2,83 s | 1,39 s |
| après, donneur lourd à 30 000 lignes | 13,52 s | 7,32 s | 6,20 s |

Le premier ACK se place juste après l’install de la région légère : le reste du
join n’est plus une fenêtre sans writer pour elle. Les durées absolues sont
celles du portable saturé ; le rapport est ce qui compte.

Sur le banc de scaling, l’effet est nul et c’est attendu : un split HOT-1
forke à l’intérieur de la cellule du donneur, le receveur n’a qu’un donneur
(`installed_grants` = 1 sur tous les runs) et son activation suivait déjà
l’unique install. Run dos à dos, 120 k lignes, limite 30 k : join 6,6 s avant
contre 7,2 s après, une seconde à 0 ACK dans les deux cas, aucun écart de
compteur. Le join à ID libre (`-join-fraction 0.5`) tombe aussi dans une seule
cellule avec les IDs équirépartis du banc (00, G0, W0 → m0). Le cas
multi-donneurs apparaît quand des IDs existants partagent un préfixe et qu’un
nouvel ID s’insère entre eux, comme dans le test ci-dessus.

Régression trouvée et corrigée par cette étape : une contribution de résumé
dont le parent se résout vers le vnode lui-même passait par `Service.Handle`,
qui ignore les requêtes de résumé et renvoyait succès ; la contribution était
perdue et une zone parente vide n’était jamais recréée (la feuille était juste,
ses ancêtres virtuels manquaient d’une ligne, la racine convergeait à 11–20
lignes près et n’y arrivait jamais, 3 runs sur 6). L’auto-envoi est accepté
localement ; `TestPushContributionToSelfIsAcceptedLocally` échoue sans le
correctif. La fenêtre « actif mais partiel » rendait ce chemin fréquent ; il
existait avant, plus rare.

## Scaling canonique, batching et ressources simulées

Le split HOT-1 est maintenant canonique : `J = D xor e_b`, un seul bit
retourné, aucun suffixe de zone. Le validateur réinfère ce bit, recalcule le
guard courant et refuse une adresse non canonique. Les contributions de
frontière destinées au même vnode sont regroupées par lots de 512 ; le scaler
lit un index des seules zones matérielles au lieu de parcourir tous les
ancêtres dérivés. Le pull de frontière passe à une minute et le fold durable de
sécurité à cinq minutes (startup et changement d’autorité restent immédiats).

Petit banc `pessimistic`, 40 k IDs, ramp 500→1 000/s, 4→8 vnodes, un vnode par
machine, limite 5 k :

| Variante | ACK | p95 | Contributions | Gets | Joins | Résultat |
| --- | ---: | ---: | ---: | ---: | --- | --- |
| avant, Update 10 s, 2 ms | 40 000 | 16 ms | 44 272 | 809 | 0,54–0,99 s | pass |
| après, 25 ms, 2 slots/machine, service min. 2 ms | 40 000 | 407 ms | 2 393 | 341 | 0,69–1,35 s | pass |

Le batching divise les RPC de contribution par 18,5 malgré une latence injectée
12,5 fois supérieure. Les 1 096 970 préfixes de la campagne 500 k et tous les
préfixes de ces runs restent exacts.

Un smoke test plus contraint (50 ms par saut, un slot et 5 ms de service par
machine, 8 k IDs à 200→400/s) conserve 8 000/8 000 ACK, 0 écart, quatre joins
de 0,81–1,02 s et 487 RPC de contribution ; p95 116 ms.

En `durable-batch`, 20 k IDs à 100→200/s, avec les mêmes 25 ms et deux slots :
20 000 ACK, aucun refus, 133 ACK/s, p95 126 ms, quatre joins 0,76–1,20 s,
convergence de `@` en 5,56 s. À 500→1 000/s le SSD local sature ; augmenter les
machines simulées n'ajoute pas de débit physique.

## Campagne 250 k à locations 96 bits : file et retard de `@`

Configuration : `pessimistic`, 250 k IDs, collections et locations de 16
caractères (96 bits chacune), rampe 300→600→900→1 200/s, un vnode initial,
cinq vnodes par machine, machines sans plafond, split canonique à 10 k, 50 ms
par saut inter-machine, deux slots et 5 ms de service par machine simulée.
Deux symptômes : la file du générateur montait dès 900/s (refus `queue_full`
à partir de 358 s) et `@` avait perdu ~43 k lignes au 8ᵉ spawn sans les
récupérer pendant la charge.

La file était un sur-dimensionnement du banc, pas un refus du mesh : 64
workers à 100 ms par écriture relayée plafonnent les clients à ~610/s (loi de
Little), et deux slots de 5 ms plafonnent chaque machine simulée à 400
requêtes/s toutes natures confondues. Le banc calcule et affiche désormais ces
deux plafonds au démarrage (`capacity:`) et avertit quand le débit offert les
dépasse. La campagne suivante utilise 256 workers et 2 ms de service.

Le retard de `@` était un défaut du chemin incrémental, isolé par élimination
grâce aux nouveaux compteurs (`pend=0`, `poll_fail=0`, `poll_chg` stable, mais
`sum_acc` bondissant à chaque tour d'Update) puis par `INDEXUS_FOLD_TRACE` :

```text
fold-trigger node=4040… install
fold node=4040… inventory=0 owned=0 repaired=0
…
fold node=4040… inventory=1568 owned=1568 repaired=853
```

Avec ACT-1 révisé, un joiner publie son activation après le retour de l'RPC
`install` : au moment où il traite l'install il n'est pas encore membre actif,
ses zones installées ne sont pas inscriptibles, `Inventory(false)` est vide et
le fold d'install ne pose rien. Les lignes n'entraient dans le cache qu'au fold
du tour d'Update suivant (~10 s pour 18 nœuds à 50 ms), un niveau de cascade
par tour ; dès que les spawns s'enchaînaient plus vite, le retard s'accumulait.
Correctif : le hook `Activated` plie l'inventaire. Vérification sur 12 k IDs,
cinq spawns : `fold-trigger … activation` plie 848 / 2 215 / 2 279 / 689 /
1 723 zones à l'activation, les folds suivants n'ont rien à réparer, le retard
reste ≤ 131 lignes pendant les spawns (2 000–2 300 avant) et `@` converge 5 s
après la dernière écriture. `TestCausalJoinerAggregatesFreshWithoutUpdate`
échoue sans le correctif (0 au lieu de 6).

Deux compléments issus de la même enquête : chaque vnode rafraîchit sa vue dès
que l'ensemble actif change, y compris sur les écritures (comparaison de digest
sur le snapshot en cache), et re-pousse ses zones dont le propriétaire du
parent a bougé ; le parent rafraîchit sa vue avant de juger une contribution.
Le poll de frontière tourne trois ticks consécutifs après un changement
d'autorité.

## Limites structurelles restantes

- La fenêtre sans writer d’une région va de l’émission du certificat par son
  donneur à l’install de cette région chez le receveur. Depuis ACT-1 révisé
  (activation dès le premier grant installé dans la cellule, forwarding des
  régions non encore détenues vers leur détenteur), elle ne dépend plus des
  autres donneurs ni de la couverture complète de la cellule : c’est la phase
  gelée d’une seule région. Mesure dos à dos ci-dessous.
- Chaque tour de copie tiède relit toute la région (enregistrements et reçus) ;
  `stage` et `install` restent proportionnels au nombre de zones ; chaque zone
  coûte plusieurs pages Bolt (≈ 20 Ko par ligne sur des données diffuses).
- Les anciennes campagnes utilisant un suffixe de zone pouvaient produire une
  géométrie plus large que nécessaire. Le split canonique à un bit, le guard et
  `ValidatePlan` imposent désormais le donor-only sur l’espace complet.
- Le budget par défaut de 64 Mo encodés par vnode est atteint vers 50 k lignes
  de ce dataset ; la campagne l’a monté à 2 Go pour isoler le déclencheur par
  nombre de lignes.
- Machines simulées : latence, slots concurrents et temps de service minimal
  sont injectables. CPU et disque physiques restent partagés. Une variante
  Docker (un `cmd/node` par conteneur avec `--cpus`/`--memory`, transport HTTP,
  issuer local) donnerait une isolation réelle ; non couverte.

Artefacts : `.local/benchmarks/scale-*` (bases Bolt supprimées après rapport),
`.local/benchmark-scale-*.log`.
