# 5. Scaling

## 5.1 Décision autoscale

La décision dépend de la nature de la pression.

```text
host imbalance / placement problem
    -> MOVE

intrinsic hot/large vnode
    -> donor-only HotTrie ADD

donor-only impossible
    -> Regional ADD

exact atomic zone
    -> explicit atomic overload
```

Il ne doit pas exister de second planner caché.

---

## 5.2 MOVE

MOVE conserve :

\[
VNodeID
\]

et change :

\[
MachineID
\]

donc :

\[
V_{active}
\]

est inchangé.

Par conséquent :

\[
\forall z,\quad Owner_{before}(z)=Owner_{after}(z)
\]

Le mapping physique doit lui-même avoir un holder unique par vnode. Une ancienne destination ne devient jamais automatiquement légitime parce qu'elle connaît le bon `VNodeID`.

---

## 5.3 HotTrie

Input :

```text
donor D
zones owned/authoritative
items
bytes
writeFast
writeSlow
capacity pressure
current local topology view
```

### Étapes

1. calculer :
   \[
   g(D)=1+\max LCP(D,U)
   \]
2. construire les candidats de fork sûrs ;
3. estimer pour chaque candidat :
   - zones capturées ;
   - items ;
   - writes ;
   - snapshot bytes ;
   - `rho`;
   - ETA vers PREPARED ;
4. scorer selon la pression ;
5. ajouter des candidats jusqu'à disparition de la pression ;
6. `ValidatePlan`;
7. préparer les composants.

### Score write

Heuristique :

\[
Score(z)\approx
\frac{WriteRelief(z)}
{ETA_{authority\ transfer}(z)}
\]

### Score disk

\[
Score(z)\approx
\frac{DroppableBytes(z)}
{ETA_{commit+GC}(z)}
\]

Le score ne change jamais la loi d'ownership.

---

## 5.4 Regional ADD

Si le donor-only safe ADD ne suffit pas :

1. choisir le plus petit préfixe fermé couvrant la pression ;
2. proposer des vnodes à l'intérieur ;
3. valider que leurs cellules restent dans la région ;
4. préparer les handoffs depuis les **authority holders courants**, pas depuis les owners du plan historique.

---

## 5.5 Activations incrémentales

Le planner doit minimiser les dépendances entre components.

Si deux nouveaux vnodes n'ont pas besoin d'être activés ensemble :

```text
Component A PREPARED -> cutover A
Component B still copying
```

Le donor commence alors à perdre de la pression immédiatement.

Le bottom-up impose l'ordre logique, pas la sérialisation.

---

## 5.6 Choix des machines

Le choix du `VNodeID` et celui du host sont séparés.

Une destination doit satisfaire :

\[
DiskAfter < C
\]

et idéalement conserver de la marge :

\[
DiskAfter \le 0.7\text{--}0.85C
\]

sous charge montante.

Pour les writes :

\[
WriteAfter \le target_H
\]

où `target_H` doit être inférieur au hard limit `H`.

Le score physique prend en compte :

- disk headroom ;
- write headroom ;
- network ;
- mirror capacity ;
- staging ;
- handoffs déjà actifs ;
- corrélation de chaleur.

Une `ResourceOffer` est advisory.

Une réservation de staging est authoritative.

---

## 5.7 Time-to-exhaustion

Pour une ressource monotone avec croissance estimée :

\[
T_{exhaust}
=
\frac{Limit-Current}{Growth}
\]

Le scale peut être déclenché si :

\[
T_{exhaust}
<
k\cdot T_{scale}
\]

où `T_scale` inclut :

```text
provision
+
snapshot
+
mirror catchup
+
freeze
+
authority transfer
```

Cette formule pilote l'anticipation, pas la correctness.

---

## 5.8 Concurrent ADD

Un component calculé sur `V` peut être confronté plus tard à :

\[
V+B
\]

avec `B` concurrent.

Sa cellule cible ne peut qu'avoir rétréci.

Le cutover doit cependant re-résoudre l'autorité courante de chaque zone, car un concurrent peut avoir obtenu cette autorité entre temps.
