# 07 — Handoff, lecture et consistance

## 1. Pipeline data plane

Pour une zone `Z`, donor `D`, receiver `J` :

```text
snapshot → copy → mirror → converge → freeze → READY
```

`READY` signifie : les octets sont prêts jusqu'à une barrière `F`. Cela ne signifie pas encore que `J` participe à XOR.

## 2. Snapshot

Sous `applyGate` :

1. `beginCopy` ;
2. capture snapshot ;
3. séquence `S` ;
4. mirror garanti ouvert avant relâche.

\[
snapshot = mutations\le S
\]

\[
mirror = mutations>S
\]

Le donor reste write leader.

## 3. Mirror

Le receiver stage les mutations. Le mirror doit pouvoir rattraper :

\[
\rho=\lambda_{writes}/\mu_{drain}<1
\]

En pratique il faut un headroom significatif : la simulation montre une explosion du temps de READY quand `ρ→1`.

Si divergence durable : abandon sans changement d'owner.

## 4. Freeze

Quand le backlog est borné :

- freeze sous le même gate que l'apply ;
- dernier watermark `F` ;
- writes suivants parked, donc pas ACKés comme appliqués chez l'ancien leader ;
- flush jusqu'à `F` ;
- receiver ACK `F`.

## 5. Pourquoi l'activation ne peut pas être zone-par-zone

Un nouveau vnode `J` prend généralement plusieurs zones. Dès que `J∈V_active`, toutes ces zones changent d'owner par XOR.

Donc :

- chaque zone atteint `READY` indépendamment ;
- on freeze un vecteur de zones ;
- on active le vnode / composant de nouveaux vnodes uniquement lorsque toutes les zones affectées sont prêtes.

Cela protège l'invariant « ownership uniquement par XOR ».

## 6. Activation

```text
durable topology intent
  ↓
CAS / fenced regional generation
  ↓
V_old → V_new
```

Puis :

- parked writes vont au nouvel owner XOR ;
- staging devient owned ;
- ancien owned devient residual ;
- Drop/GC retire le residual plus tard.

## 7. Budget physique

Avant activation : donor a encore l'owned ; receiver a staging.

Après activation : receiver a owned ; donor a residual.

D'où :

\[
PhysicalLoad=Owned+Residual+Staging+ReservedIncoming
\]

Le staging n'est jamais « gratuit ».

## 8. Parent/enfant et MATERIALIZE

Un parent peut être chez `J1` et son enfant chez `J2`.

Le parent contient des markers et agrégats, pas nécessairement le payload de l'enfant.

Créer un nouvel enfant est une mutation structurelle du parent :

- avant freeze parent → doit être mirrored ;
- après freeze → doit être parked ;
- les writes ordinaires dans un enfant déjà matérialisé peuvent continuer sur son propre owner si les agrégats parents gardent leur sémantique eventual/delta.

Les simulations ont montré des pertes de MATERIALIZE si le gate ancêtre n'est pas respecté.

## 9. Lecture et forwarding

### Avant activation

Donor est owner et sert les reads/writes. Receiver shadow refuse les clients et peut rediriger vers donor.

### Après activation

Donor devient `FORWARD_ONLY` :

```text
stale client → old donor → resolve current owner → forward / MOVED
```

Le donor ne sert jamais son residual comme authoritative read.

Une `ForwardTrace` peut garder :

```text
retired_generation
barrier_F
immediate_target_hint
topology_delta_digest
TTL
```

Le hint est une optimisation ; en cas de reconfiguration suivante, on refait un lookup XOR current generation pour éviter les longues chaînes de forwarding.

## 10. Garantie par zone

Sous les hypothèses :

- ordre monotone des mutations ;
- snapshot/mirror sans trou ;
- freeze ;
- receiver ≥ F ;
- activation fenced ;
- forwarding des routes stale ;

l'histoire est :

\[
D:[1..F]\;||\;J:[F+1..]
\]

Le cutover constitue un point de linéarisation naturel **par zone**.

Cela ne crée pas automatiquement un snapshot transactionnel multi-zones. Un subtree read atomique exigerait MVCC / read timestamp supplémentaire.
