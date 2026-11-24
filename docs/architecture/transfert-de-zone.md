# Transfert de zone

**Statut : actuel.** Code : `internal/mesh/service.go` (`Join`, `handoffLocked`,
`transferZones`), `internal/mesh/flip_units.go` (`flipUnit`, `cutoverLot`),
`internal/storage/causal_zone.go`, `internal/storage/zone_states.go`,
`internal/storage/permission.go`.
Règles : AUTH-1, AUTH-3, ZONE-1, ZONE-2, MIG-1, HND-2, HND-4, FWD-1, ACT-1,
XFER-KEYS-1, XFER-LOT-1 ([registre](../protocol/invariants.md)).

Ce document remplace, pour le fonctionnement actuel, `protocol/handoff.md`,
`protocol/transfer-units.md`, `protocol/transfer-state-keys.md` et
`protocol/zone-transfer-scope.md`. Ceux-ci restent la trace de leurs
décisions.

## Qui peut écrire une zone

**Garantie (AUTH-1, AUTH-3).** À tout instant, au plus un disque peut acquitter
une écriture sur une zone donnée, et c'est celui qui détient l'autorité
installée.

**Mécanisme.** Un seul prédicat décide, `Store.writableIn`
(`storage/permission.go`). `ApplyRecord` le refait dans la transaction même du
commit. Il combine quatre entrées :

1. **Placement** : le vnode de ce disque est actif et placé sur ce disque
   (`placed`), sinon `ErrNotReady` ou `ErrNotOwner`.
2. **Détenteur** (`zoneHolder`) : le grant de la région dans le réplica, surchargé
   par un transfert de zone ouvert que ce disque détient en lignes
   (XFER-KEYS-1). Ce doit être ce disque, sinon `ErrNotOwner`.
3. **Gel sortant** (`outgoingFrozen`) : la zone est gelée par un transfert que
   ce disque envoie, sinon on renvoie `ErrFrozen`.
4. **Installation** : le jeton du grant est installé ici, ou bien ce disque a
   installé la zone pour l'opération exacte qui la lui transfère. Sinon
   `ErrNotReady`.

`readableIn` et `flippedIn` sont des variantes de lecture de ce même prédicat :
une zone gelée reste lisible à la source, et le receveur peut nommer les zones
déjà basculées.

## Le join, piloté par le receveur

```mermaid
sequenceDiagram
  participant R as receveur (nouveau vnode)
  participant S as source (donneur)
  R->>R: intention + placement (Knowledge)
  R->>S: handoff(région ∩ cellule de R)
  S->>S: BeginCausal : transfert granulaire, S reste écrivain
  S->>R: copie + miroir (copyAndMirror)
  loop par lot de zones (flipUnit)
    S->>R: rattrapage du miroir (copyLot)
    Note over S: beginCutover + FreezeZones : la zone n'a plus d'écrivain
    S->>R: dernier delta (mirrorOffer)
    S->>R: stage-zone (sceaux) : R vérifie (CertifyZones)
    S->>S: EmitZoneTransfers : lignes « zone → R au seq X »
    S->>R: install-zone
    R->>R: InstallZones : R écrit la zone
    R->>R: 1er lot : publishActivation (nouveau Knowledge)
    S->>S: AckZoneInstalls, endCutover
  end
  S->>S: FreezeRegion : la région se ferme aux nouvelles zones
  S->>R: zones restantes, puis stage (région)
  S->>S: EmitCausal : certificat de région
  S->>R: install (InstallCausal)
  S->>S: CompleteCausal, puis collecte en arrière-plan
```

### 1. Ouverture

Le receveur publie son intention et son placement, calcule sa cellule XOR et
appelle chaque donneur dont un grant recouvre cette cellule (`Service.Join`).

Côté source, `BeginCausal` ouvre un transfert **granulaire**. La source reste
propriétaire et accepte les écritures. `handoffMu` sérialise les handoffs
donneurs sur un même disque.

### 2. Copie à chaud

`copyAndMirror` copie les zones. Les écritures arrivées pendant la copie sont
répercutées chez le receveur.

### 3. Bascule par lots (XFER-LOT-1)

`transferZones` range les zones à transférer, les plus chaudes d'abord, en lots
dont la taille s'adapte (`adaptiveUnit`) à une **cible** de 150 ms de gel par
lot. Ce n'est pas une borne. Pour chaque lot, `cutoverLot` :

- a. **rattrapage** (`copyLot`) : le miroir est complété jusqu'à ce que le retard
  soit petit, sans geler. Les dépendances causales du lot sont échangées à ce
  moment-là : les étapes c à e utilisent ensuite des réponses compactes, sans
  attendre Knowledge ([knowledge.md](knowledge.md#transport-entre-pairs)) ;
- b. **gel** : `beginCutover` pose une barrière, puis `FreezeZones` gèle les
  zones. À partir de là, ces zones n'ont plus d'écrivain ;
- c. **dernier delta et sceaux** : `mirrorOffer`, puis `stage-zone` avec les
  sceaux. Le receveur vérifie chaque sceau contre sa copie (`CertifyZones`). Si
  elle diffère, la source envoie le snapshot gelé lui-même, que le receveur
  vérifie contre le même sceau ;
- d. **cession** : `EmitZoneTransfers` écrit, en lignes chez la source, le fait
  « zone → receveur au seq X ». Une cession émise ne s'annule plus
  (`TestAbortCausalRefusesAfterEmit`) ;
- e. **installation** : `install-zone` chez le receveur (`InstallZones`), qui
  peut désormais écrire ces zones. À son premier lot, il publie son activation
  (`publishActivation`) ;
- f. **fin** : `AckZoneInstalls` chez la source, puis `endCutover`.

La période sans écrivain d'une zone va de b à e. `transferProgress.hold` en
garde le maximum par transfert, et le log « zone cutover » le donne par lot.

### 4. Clôture régionale

Après deux passes, `FreezeRegion` (ou `ForceFreezeRegion` si de nouvelles zones
continuent d'apparaître) ferme la région aux zones nouvelles. Suivent :

- les zones restantes (`transfer-stragglers`) ;
- `SealCausalRegion`, puis `stage` des zones non basculées une à une ;
- `EmitCausal` (le certificat de région), puis `install` (`InstallCausal`) ;
- `CompleteCausal`, et la collecte des octets de la source en arrière-plan
  (`CollectTransferred`).

La clôture régionale porte une responsabilité que les lots n'ont pas. Une zone
née pendant le transfert entre dans le `MigrationSet` (`noteMigrationZone`), et
le certificat de région consomme le grant de toute la région, zones absentes
comprises (ZONE-2, MIG-1). C'est pour cela que les deux chemins, par lots et par
région, coexistent.

## Ce que voient les écritures pendant le transfert

Le chemin détaillé est dans [chemin-ecriture.md](chemin-ecriture.md).

| Moment | Une écriture sur la zone… |
| --- | --- |
| avant le gel du lot | est appliquée par la source, puis répercutée au receveur |
| zone gelée (b → e) | reçoit `ErrFrozen` à la source ; si la barrière du même processus est active, elle attend au plus 500 ms, puis relit le détenteur |
| zone cédée, pas encore installée | est relayée vers le receveur, qui ne peut pas encore l'acquitter : elle est refusée (`ErrNotOwner` ou `ErrNotReady`, au plus `MaxWriteHops` relais), et le client réessaie |
| zone installée chez le receveur | est relayée par la source au receveur (un saut de plus) tant que l'écrivain route par l'ancienne vue |
| après l'activation, pour l'écrivain qui la connaît | arrive directement au receveur si l'écrivain route par cellule (`WriteTarget`). Le nœud d'entrée, lui, résout la zone (`ZoneHolder`) et continue d'envoyer à la source jusqu'au certificat de région |

## Reprises

Voir la matrice [pannes.md](pannes.md). Les tests qui la vérifient :

- `TestGranularHandoffResumesFrozenAndLostACKWithoutOverwritingLiveWrites`
- `TestMirrorConcurrentWritesAndLostInstallACK`
- `TestCausalZoneCycleAndCrashCuts`
- `TestCollectTransferredFinishesAfterRestartBeforeFinalStep`

## Mesures

[../benchmarks/elasticity.md](../benchmarks/elasticity.md) et
[../benchmarks/ramp.md](../benchmarks/ramp.md) donnent les mesures AWS (avec
leurs commits). `TestMeasuredGranularHandoff` (`internal/mesh`,
`INDEXUS_HANDOFF_MEASURE=1`) mesure, en local, le délai entre le gel et l'ACK
d'installation, ainsi que le premier ACK chez le receveur.
