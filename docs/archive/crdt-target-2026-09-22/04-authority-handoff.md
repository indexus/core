# 4. Autorité et handoff

## 4.1 Séparer routing et authority

`View.Owner(zone)` répond :

> Où une vue locale pense-t-elle que la zone devrait être routée ?

`Authority(zone)` répond :

> Qui a actuellement le droit d'ACK une mutation ?

Pendant convergence :

\[
TopologyOwner(z)\neq AuthorityHolder(z)
\]

est autorisé.

---

## 4.2 Chaîne causale d'autorité

Pour une zone :

\[
A_0\rightarrow A_1\rightarrow A_2\rightarrow\dots
\]

Chaque transfert est immuable :

```go
type TransferCertificate struct {
    Zone        ZoneID
    Previous    Digest
    From        VNodeID
    To          VNodeID
    Barrier     Seq
    DataDigest  Digest
    Component   ComponentID
    OperationID OpID
}
```

Le holder courant doit persister le fait qu'il a transféré avant que le nouveau holder puisse devenir autoritaire.

Invariant :

> Un même head d'autorité ne peut produire qu'un seul successor valide.

Deux tentatives concurrentes depuis le même head sont sérialisées localement.

---

## 4.3 Handoff d'une zone

### PREPARE

Sous le gate :

1. ouvrir le mirror ;
2. établir une frontière de snapshot immutable `S`.

Puis relâcher le gate.

Le snapshot couvre :

\[
[1,S]
\]

Le mirror couvre :

\[
(S,\dots]
\]

La zone reste writable sur le donor.

### COPY + MIRROR

Copier le snapshot vers staging.

Appliquer les mutations miroir de façon idempotente et ordonnée.

État :

```text
PREPARED
```

quand le snapshot est copié et le mirror suffisamment convergé.

`PREPARED` n'est pas frozen.

### FREEZE

Le donor pose une barrière :

\[
F
\]

Mutations :

\[
seq\le F
\]

doivent exister sur le receiver.

Mutations :

\[
seq>F
\]

ne sont plus ACKées par le donor ; elles sont parked/retry.

Après flush jusqu'à `F` :

```text
CUTOVER_READY
```

### TRANSFER AUTHORITY

1. donor persiste le `TransferCertificate`;
2. receiver persiste certificat + état durable through `F`;
3. receiver ACK le transfert ;
4. donor devient `FORWARD_ONLY`;
5. receiver peut ACK les nouvelles mutations.

### PUBLISH TOPOLOGY

L'`ActivationOp` CRDT est publié après que les transferts d'autorité nécessaires au composant sont durables.

Un receiver peut republier l'opération après crash/restart si le certificat prouve que le cutover a eu lieu.

---

## 4.4 Bottom-up

Pour les zones structurellement liées :

\[
child\rightarrow parent
\]

en phase de préparation.

Un parent peut commencer à se préparer quand ses enfants **changés** sont `PREPARED`.

Il n'attend pas leur freeze.

Cutover final :

```text
children freeze
parents freeze
authority certificates
activation op
```

Les branches indépendantes restent parallèles.

---

## 4.5 Handoff stale

Un handoff mémorise l'`AuthorityHead` observé au départ.

Au freeze/transfert :

```text
if current authority head != expected head:
    abort/rebase
```

Ainsi un plan stale ne peut pas transférer l'autorité depuis un ancien holder.

---

## 4.6 Forwarding

### Vieille topologie

```text
client -> old topology owner D
D knows D->J
D -> J
```

### Nouvelle topologie mais ancien holder

```text
client -> J
J does not yet hold authority
J -> current authority D
```

Dans les deux cas, une seule autorité ACK.

Un forward peut embarquer :

```text
topology delta
authority certificate/head
```

pour accélérer la convergence du caller.

---

## 4.7 Reads

Un nœud ne sert une lecture authoritative que s'il détient l'autorité courante.

Les bytes residual sont uniquement :

- recovery ;
- GC ;
- éventuellement source de recopie explicitement validée.

Ils ne sont jamais une lecture normale.

---

## 4.8 Recovery

### Crash avant transfert d'autorité durable

Le donor reste holder.

Le handoff peut être abandonné/repris.

### Crash après transfert durable

Le certificat est la vérité.

Le receiver récupère son rôle depuis le certificat durable.

Le donor redémarré doit rester `FORWARD_ONLY`.

### Perte définitive du holder

Sans réplication des données/autorité, Indexus préfère la safety :

```text
writes unavailable
```

Il ne fabrique pas un nouveau holder.

---

## 4.9 GC

Le residual du donor peut être supprimé seulement après :

1. receiver durable through `F`;
2. transfer certificate durable chez le receiver ;
3. activation record durable ou reconstructible ;
4. donor durablement `FORWARD_ONLY`.

La forwarding metadata peut survivre aux bytes.
