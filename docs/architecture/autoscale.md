# Autoscale

> **Transition du 25 novembre 2026.** Cette carte décrit le prédécesseur.
> Les appels liés aux preuves globales, aux checkpoints et au placement doivent
> être relus avec le [nouveau contrat](../protocol/local-permissions.md).
> La [qualification](../protocol/local-permissions-verification.md) distingue
> remplacement branché et qualification distincte ; aucun ancien benchmark ne qualifie celle-ci.

**Statut : actuel.** Code : `indexus/autoscale.go` (`AutoscaleTick`,
`holdForTransfers`), `internal/autoscale/autoscale.go` (`Controller.Tick`,
`evaluatePressure`), `internal/adapter/provisioner`, `cmd/provisioner`,
`ops/experiment/elastic/spawn.sh`.
Règles : AUTO-1, AUTO-2, AUTO-3, SCALE-1, SPAWN-1, JOIN-1, COLD-2, HOT-1
([registre](../protocol/invariants.md)).

## Ce que fait l'autoscale, et ce qu'il ne fait pas

L'autoscale **demande de la capacité** : un vnode sous pression demande au
provisioner d'en démarrer d'autres. Il ne donne aucun droit d'écrire et ne
déplace aucune donnée. Ce sont les nouveaux vnodes qui rejoignent le réseau et
prennent une part de la cellule par un transfert
([transfert-de-zone.md](transfert-de-zone.md)).

Il ne réduit pas non plus la topologie : un vnode froid est replié par
compaction causale (COLD-2).

```mermaid
flowchart LR
  T[tick de maintenance] --> H{transferts ouverts\net en progression ?}
  H -- oui --> W[attendre]
  H -- non --> P{pression ?}
  P -- non --> W
  P -- oui --> S{scale-up déjà en vol ?}
  S -- oui --> W
  S -- non --> PS[POST provisioner : N vnodes, PreferNear]
  PS --> J[nouveau vnode : Join]
  J --> D{donneur : encore voulu ?}
  D -- non --> NN[ErrNotNeeded]
  D -- oui --> X[transfert]
```

## Quand il demande

`Controller.Tick` évalue la pression (`evaluatePressure`) sur une fenêtre. Les
signaux sont la mémoire, le CPU, le disque libre, le nombre d'items possédés
(`ItemsLimit`) et le débit d'écriture (`WritesLimit`). Chacun a son seuil et sa
durée de maintien, et un délai de refroidissement de 15 s par défaut suit
chaque demande. Le mode `ItemsOnly` sert aux expériences sur hôtes partagés.

Une seule demande peut être en vol par vnode (SCALE-1). Elle se termine quand
un vnode actif apparaît à moins de 64 bits de la cible (SPAWN-1), ou au bout de
3 minutes (`scaleUpPatience`) si aucun n'est apparu.

La demande indique où placer les nouveaux vnodes : `PreferNear`, tiré d'un plan
de topologie validé (HotTrie ou ADD régional, HOT-1). Sans plan valide, aucune
demande ne part.

La réservation durable d'un plan est distincte de cette demande en vol. Elle
retient un point cible et le propriétaire de placement de ce point avant la
demande. Le processus qui arrive conserve une identité neuve (SPAWN-1) : son
nom n'est donc pas comparé au nom exact de la cible.

Dès que la vue de placement place ce point chez un autre vnode actif, la
réservation est satisfaite et retirée lors de la fusion de membership. Le
planificateur réévalue ensuite la charge restante. Une annonce éloignée qui ne
change pas ce propriétaire et un changement d'adresse physique du même vnode
ne satisfont pas la réservation. Une identité retirée ne compte pas comme un
propriétaire actif. Le rejeu d'une
annonce ne recrée pas une réservation effacée.

Il s'agit d'une décision de capacité, jamais d'une preuve de droit d'écrire :
les droits installés sur disque continuent seuls à autoriser un ACK. L'activation
d'un premier morceau peut donc débloquer la planification sans attendre la
copie de toute une région. La nouvelle forme de ces métadonnées locales n'a
pas de conversion des anciennes réservations de disques de développement.


`ClientWritesBlocked` ne refuse les écritures clientes qu'en cas
d'épuisement mémoire mesuré. Un provisionnement en cours n'est jamais une
raison de refuser une écriture autorisée.

## Pendant un transfert (AUTO-3)

**Garantie.** Tant que les transferts de ce disque progressent, l'autoscale ne
prend pas de décision. Pendant un transfert, les zones et items possédés
bougent : ils seraient comptés deux fois. L'autoscale attend aussi longtemps que
nécessaire tant que des étapes sont commitées. Il reprend s'il n'y a eu aucune
étape commitée pendant 3 minutes (`transferStallLimit`), depuis la dernière ou
depuis que le transfert a été vu ouvert, et il l'annonce par un seul warning.

**Mécanisme.**

- **Une étape** est un commit `updateCausal` qui a réellement écrit : la seq
  zonelog a avancé sous `writeMu` (`Store.LastTransferStep`). Cela couvre le
  début, le gel, le stage, l'émission, l'installation, l'ACK, la fin,
  l'annulation, la collecte, un déplacement ou un drain à froid.
- **Ne comptent pas** : un appel qui ne change rien, une fusion de membership
  (gossip), une écriture de secours.
- **Après un redémarrage**, le délai repart de zéro.

**Ce que la reprise ne fait pas.** Elle se contente de redemander de la
capacité. Elle ne relance pas le transfert bloqué et ne l'abandonne pas. Qu'un
nouveau transfert puisse démarrer, c'est toujours le protocole de transfert qui
en décide.

Tests : `TestHoldForTransfersFollowsStepsNotTotalDuration`,
`TestLastTransferStepCountsOnlyCommitsThatWrite`.

## Côté donneur

Un vnode démarré par l'autoscale le dit dans sa demande de handoff
(`Request.Spawned`). Le donneur ne lui cède rien s'il n'a plus été sous
pression depuis 30 s (`wantedFor`), et lui répond `ErrNotNeeded`.

## Mesures

[../benchmarks/elasticity.md](../benchmarks/elasticity.md) et
[../benchmarks/ramp.md](../benchmarks/ramp.md) (AWS, avec commits et
commandes). Les runs du 23 novembre 2026 en `STEP_ROUTE=direct` ne sont pas
encore consignés dans ces pages.

### Capacité physique et capacité du protocole

Le harnais AWS distingue le nombre initial de machines, les slots par machine
et la limite de flotte. Cette dernière est une politique rechargeable, bornée
par le budget, le quota vCPU et une éventuelle limite opérateur ; elle ne fige
plus un nombre maximal de vnodes dans le provisioner au démarrage.
Le détail et la commande de mise à jour sont dans
[Machines on demand](../../ops/experiment/README.md#machines-on-demand-aws).
Une autorisation de lancer une machine ne constitue jamais une autorité de zone.

La cible CPU par défaut est 60 %. Sous Linux, les facts de placement prennent
le maximum entre la somme du CPU des vnodes et le CPU total de l’hôte
(`/proc/stat`, attente d’I/O et CPU volé inclus comme capacité indisponible). Pour admettre un nouveau receveur, le placement
ajoute au CPU mesuré son coût estimé et exige que le total reste dans cette cible.
Il conserve au moins 40 % de mémoire et de disque libres lorsque les mesures
sont disponibles. Un plafond de flotte ne permet plus de forcer une destination
qui échoue à ces contrôles. Un inventaire modifié entre décision et application
ne déclenche plus un repli sur un slot non contrôlé : la cible choisie est gardée
et un endpoint devenu indisponible fait échouer le spawn. Ce sont des cibles sur mesures, pas des limites matérielles
instantanées. Le mode historique sans faits de ressources, fondé sur les slots,
ne fournit pas cette admission ; les campagnes de ressources doivent disposer
de leurs agents `/facts` et contrôler les raisons de placement.

Le harnais active les signaux CPU/mémoire/disque avec `RESOURCE_SIGNALS=true`,
y compris en présence de `ITEMS` et `SCALING_WRITES`. Voir le
[dimensionnement du scénario 16k/s](../benchmarks/aws-16k-sizing-2026-11-26.md).

### Demande mesurée pendant un transfert

Le compteur de demande continue désormais d’être échantillonné pendant les
transferts. Une reprise du contrôleur ne moyenne donc plus le débit actuel sur
toute la durée d’un join. La protection AUTO-3 reste en place : une décision
qui redélègue des zones exige une charge retenue et une autorité stables.
Le harnais peut déclencher sur `SCALING_WRITES`, indépendamment de `WRITE_CAP` ;
`ITEMS=0` désactive le seuil de volume. Voir le
[diagnostic et les validations](../benchmarks/transfer-recovery-20261124.md).

## Coût de préparation et progression

Le spawn énumère maintenant les noms du plan validé entier, dans son ordre, puis
les réserve durablement. Il ne construit plus un DAG d'activation uniquement
pour ordonner ces noms. L'ancien modèle reste un test historique, pas un accord
global préalable au ticket d'un morceau.

Un transfert ouvert ne bloque plus à lui seul la demande : un droit natif déjà
installé et délégable peut soulager le nœud avant la fin du join. Si aucun droit
n'est délégable, la pause attend la progression des transferts ; les trois minutes
concernent l'absence de progrès. Cela ne restitue jamais un droit par timeout.
Voir [l'analyse](../design/scaling-and-control-costs.md).
