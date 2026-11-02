# 1. Modèle global

## 1.1 Trois couches indépendantes

Indexus sépare trois problèmes.

### Géométrie

Pour une vue locale `V` :

\[
Owner(z,V)=\arg\min_{v\in V} XOR(ID(z),ID(v))
\]

Cette fonction est pure.

### Convergence

Chaque nœud maintient une réplique de la topologie :

\[
V_A,\;V_B,\;V_C,\dots
\]

Pendant une partition :

\[
V_A \neq V_B
\]

est autorisé.

Sous quiescence et livraison éventuelle des deltas :

\[
V_A=V_B=\cdots=V^*
\]

donc :

\[
Owner(z,V_A)=Owner(z,V_B)=Owner(z,V^*)
\]

### Autorité

Le droit d'ACK une mutation ne découle pas uniquement de `Owner(localView)`.

Pour chaque zone, l'autorité forme une chaîne causale :

\[
D\rightarrow J\rightarrow K\rightarrow\dots
\]

Une seule extrémité de cette chaîne peut ACK.

---

## 1.2 Principe central

\[
\boxed{
\text{stale topology may misroute}
\quad\text{but must not create stale authority}
}
\]

Un client avec une vieille vue peut contacter `D` alors que la nouvelle topologie route vers `J`.

Si `D` a transféré son autorité :

```text
client -> D -> J
```

`D` est `FORWARD_ONLY`; il ne sert pas son résidu.

---

## 1.3 Failure model

La première version suppose :

- crash/restart ;
- duplication et réordonnancement réseau ;
- perte temporaire de messages ;
- partitions réseau ;
- anti-entropy éventuelle après guérison ;
- stockage local durable sans rollback silencieux ;
- une identité vnode ne peut pas être clonée simultanément depuis un vieux disque writable.

Elle ne garantit pas :

- disponibilité d'une zone si son détenteur d'autorité est définitivement perdu ;
- récupération après perte définitive du seul disque contenant les données ;
- tolérance byzantine ;
- snapshot global multi-zone ;
- convergence dans un temps borné sous réseau asynchrone.

La topologie peut être répliquée sans que les données le soient.

---

## 1.4 Safety vs liveness

### Safety

Doit rester vraie même sous partition :

- un seul détenteur d'autorité par zone ;
- un write ACKé n'est pas perdu par un handoff ;
- capacité physique jamais dépassée ;
- un residual n'est jamais authoritative ;
- un ADD safe n'agrandit pas sa zone de responsabilité au-delà de la région autorisée.

### Liveness

Nécessite des hypothèses :

- livraison éventuelle des deltas ;
- retour du détenteur d'autorité ou accès à sa chaîne de transfert ;
- `rho < 1` pour qu'un mirror converge ;
- capacité disponible sur les destinations.

---

## 1.5 État stable

À l'état stable :

1. toutes les répliques topology ont fusionné les mêmes activations ;
2. pour chaque zone, `TopologyOwner == AuthorityHolder` ;
3. les anciennes traces ne sont plus nécessaires pour la performance ;
4. les residuals admissibles ont été supprimés ;
5. les forwards ne servent plus qu'aux clients très stale.

L'écart temporaire suivant est normal :

```text
local topology owner = J
current authority    = D
```

ou l'inverse.

La safety vient de `AuthorityHolder`, le routage converge vers `TopologyOwner`.
