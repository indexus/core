# 3. Topologie CRDT

## 3.1 Première version : activations monotones

Le CRDT v1 n'effectue que des ADD logiques.

L'état abstrait est :

\[
T=\{ActivationOp\}
\]

Le merge est l'union :

\[
Merge(A,B)=A\cup B
\]

Donc :

\[
Merge(A,B)=Merge(B,A)
\]

\[
Merge(Merge(A,B),C)=Merge(A,Merge(B,C))
\]

\[
Merge(A,A)=A
\]

Ces trois lois sont obligatoires.

---

## 3.2 ActivationOp

Forme logique recommandée :

```go
type Dot struct {
    Origin  VNodeID
    Counter uint64
}

type Frontier map[VNodeID]uint64

type ActivationOp struct {
    ID           Dot
    Context      Frontier
    Adds         []VNodeID
    Component    ComponentID
    PreparedHash Digest
}
```

`Adds` peut contenir plusieurs vnodes appartenant au même composant d'activation.

Les opérations sont immuables et identifiées de façon unique.

Deux opérations qui ajoutent le même `VNodeID` restent idempotentes du point de vue logique : `V_active` est un set.

La couche de placement doit néanmoins garantir qu'un vnode logique n'a qu'un host servant à un instant donné.

---

## 3.3 Vue matérialisée

\[
V_{active}
=
V_{bootstrap}
\cup
\bigcup_{op\in T} op.Adds
\]

Dans v1 :

\[
V_{active}
\]

ne diminue jamais.

`Current()` doit renvoyer une vue immutable.

---

## 3.4 Frontier

Le `Frontier` sert à :

- savoir quels dots ont déjà été vus ;
- demander uniquement les deltas manquants ;
- détecter qu'un plan a été calculé sur une vue plus ancienne ;
- reproduire et tester les ordres de livraison.

Il ne sert pas à élire un leader.

---

## 3.5 Anti-entropy

### Passive

Chaque échange P2P peut transporter :

```text
TopologyDigest
Frontier
```

Si les frontiers diffèrent :

```text
send missing topology deltas
```

### Active

Périodiquement :

```text
choose peer
exchange frontier
send missing deltas
merge received deltas
```

Le protocole doit être correct avec :

- duplication ;
- réordonnancement ;
- batch ;
- retransmission.

---

## 3.6 Convergence

Sous deux hypothèses :

1. aucune nouvelle opération n'est créée après un instant donné ;
2. chaque opération durable finit par être délivrée à chaque réplique vivante ;

alors :

\[
T_i=T_j
\]

pour toutes les répliques, donc :

\[
V_i=V_j
\]

et :

\[
Owner(z,V_i)=Owner(z,V_j)
\]

pour toute zone.

Il n'existe **aucune borne déterministe** de convergence sans hypothèse réseau supplémentaire.

---

## 3.7 Plans calculés sur une vue stale

Un `TopologyPlan` contient :

```text
BaseFrontier
Adds
```

`ValidatePlan` calcule les changements sur la vue observée.

Juste avant cutover :

1. lire `CurrentView`;
2. recalculer :
   \[
   Changed_{now}=Diff(CurrentView,CurrentView+Adds)
   \]
3. vérifier :
   \[
   Changed_{now}\subseteq Changed_{base}
   \]
   si seuls des ADD ont eu lieu ;
4. vérifier que chaque zone de `Changed_now` est préparée depuis **son autorité courante** ;
5. sinon rebase/abort.

Si l'inclusion précédente échoue, la reconfiguration n'est plus un simple ADD monotone compatible avec le plan de base : elle doit être recalculée.

---

## 3.8 Activations concurrentes

Deux components indépendants peuvent être publiés dans n'importe quel ordre.

S'ils se disputent une zone, la topologie peut converger sans coordination globale, mais **l'autorité de la zone est sérialisée par son holder courant**.

Le perdant rebase son handoff depuis la nouvelle autorité.

---

## 3.9 Compaction du CRDT

Le modèle abstrait est un set d'opérations, mais l'implémentation n'est pas obligée de conserver tout l'historique.

Un checkpoint durable peut contenir :

```text
materialized active set
frontier
digest
recent deltas
```

Un peer trop ancien reçoit un snapshot de l'état au lieu de tous les anciens deltas.

La correctness dépend du state matérialisé + frontier, pas de la conservation infinie du journal.
