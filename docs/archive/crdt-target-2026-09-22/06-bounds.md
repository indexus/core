# 6. Bornes et attentes

## 6.1 Capacité disque

Pour une machine :

\[
PhysicalLoad=
Owned+
Residual+
Staging+
ReservedIncoming
\]

Invariant dur :

\[
PhysicalLoad\le C
\]

Une mutation utilisateur qui augmente `Owned` passe par la même admission que le staging.

---

## 6.2 Capacité write

Si chaque machine supporte au plus `H` writes/s et si une zone atomique représente une fraction `p_max` du trafic total :

\[
\Lambda\le MH
\]

et :

\[
\Lambda\le\frac{H}{p_{max}}
\]

donc :

\[
\boxed{
\Lambda_{max}\le
\min(MH,\frac{H}{p_{max}})
}
\]

La première borne suppose une granularité suffisante et un bon placement.

La seconde est une borne atomique : ajouter des machines ne la dépasse pas.

---

## 6.3 Mirror

Soit :

\[
\lambda=\text{arrival rate des mutations}
\]

\[
\mu=\text{drain rate du mirror}
\]

\[
\rho=\lambda/\mu
\]

Pour un backlog `B`, si les taux restent stables :

\[
T_{catchup}\approx\frac{B}{\mu-\lambda}
\]

pour :

\[
\rho<1
\]

La durée diverge quand :

\[
\rho\rightarrow1^-
\]

Si :

\[
\rho\ge1
\]

durablement, le handoff ne doit pas entrer en freeze en espérant rattraper magiquement.

---

## 6.4 Blocage write

La longue phase snapshot/copy/mirror ne bloque pas les writes.

Le blocage se limite idéalement à :

```text
freeze F
-> final mirror flush
-> authority certificate
-> receiver durable ACK
```

Le temps n'est pas mathématiquement borné sans hypothèse réseau/disque.

Le protocole garantit la safety, pas une latence maximale absolue.

---

## 6.5 Topology convergence

En réseau asynchrone :

\[
\text{aucune borne déterministe}
\]

sans hypothèse de délai.

Sous gossip aléatoire normal et nœuds communicants, on s'attend à une diffusion logarithmique en nombre de rounds dans les modèles épidémiques usuels, mais ce n'est **pas une garantie de protocole**.

La spec ne dépend que de :

> eventual delivery after quiescence.

---

## 6.6 Forwarding

Une route stale peut suivre plusieurs anciens holders.

Sans compression, le nombre de hops peut être proportionnel au nombre de transferts d'autorité inconnus du caller.

Un `MaxForwardHops` protège l'exploitation mais ne doit pas transformer un dépassement en faux résultat vide.

Après dépassement :

```text
fresh resolve / topology sync / explicit error
```

---

## 6.7 Taille du CRDT

En v1 ADD-only :

\[
|V_{active}|
\]

est monotone.

Sans protocole de retire :

\[
|V_{active}(t+1)|\ge|V_{active}(t)|
\]

Il n'existe donc pas de borne stable en fonction du nombre de machines seulement.

La metadata peut être checkpointée :

\[
O(|V_{active}| + recent\ deltas)
\]

au lieu de conserver tous les anciens ActivationOps.

---

## 6.8 Autorité metadata

Sans compaction, la chaîne de transfert d'une zone croît avec le nombre de changements de holder.

La première version privilégie la simplicité/safety.

Une compression ultérieure devra conserver une preuve suffisante du head courant et permettre aux stale holders de forwarder correctement.

---

## 6.9 Disponibilité sous partition

Si un client peut joindre l'authority holder :

- stale topology n'empêche pas la safety ;
- le forwarding peut restaurer le chemin.

Si le holder est isolé/injoignable :

\[
\text{writes unavailable}
\]

pour cette zone.

C'est volontaire tant que les données ne sont pas répliquées avec un protocole de failover sûr.

---

## 6.10 Pas de snapshot global implicite

Une traversée multi-zone ou multi-collection peut observer des états de moments différents.

La convergence topology ne fournit pas :

\[
global\ MVCC\ snapshot
\]

Un watermark/MVCC séparé serait nécessaire.
