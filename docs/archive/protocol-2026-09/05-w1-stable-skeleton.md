# 05 — W1 Stable Skeleton

## 1. Motivation

Le problème de la compaction pure vers le minimum absolu de vnodes est qu'elle peut rendre la prochaine reconfiguration très large. Indexus préfère conserver une granularité logique supplémentaire si elle permet de petites transitions prévisibles.

Le skeleton est donc une **réserve de manœuvrabilité**.

## 2. Invariant de base

Une cellule `R=p*` est protégée si :

\[
Load(R)\le S<C
\]

et :

\[
|V_R|\ge1
\]

Pour tout vnode interne :

\[
load(v)\le Load(R)\le S
\]

Donc une constellation interne non vide ne peut pas dépasser `S` en volume logique.

## 3. Pourquoi `W≈1`

On peut reconfigurer :

```text
A B C
→ A B C X
→ A C X
→ A X
→ X
```

sans vider la cellule. Chaque membership delta ne touche qu'un ID.

Le data plane reste bien sûr soumis aux réservations physiques et handoffs.

## 4. Stabilisation

Si `S=sC`, alors à distribution stable :

\[
V_{anchor}\approx\frac{N}{S}=\frac{C}{S}\frac{N}{C}\approx\frac{1}{s}M^*
\]

Pour `s=0.35` :

\[
V_{anchor}\approx2.86M^*
\]

Il est donc normal d'avoir 45–50 anchors pour ~16 machines.

## 5. Paramétrage initial recommandé

Point de départ expérimental, pas constante normative :

- `S_size ≈ 0.30–0.35 C` ;
- `split_trigger` basé sur projection/growth, pas à `S` exact ;
- `merge_trigger` sensiblement inférieur, par ex. `~0.55–0.65 S_split` ;
- cooldown long ;
- workers conservés via lease pour absorber les hotspots récurrents.

## 6. Volume versus chaleur

La garantie W1 est très forte sur les ressources additives dont **le total de cellule** est sous le hard budget.

Pour la chaleur instantanée, un burst peut exiger plusieurs workers avant que l'état redevienne sous `H`. On distingue donc :

- `write_fast` → workers temporaires ;
- `write_slow` → éventuel refinement structurel du skeleton.

Un micro-batch `W2` d'activation peut rester un emergency fast path si aucun ADD unique n'améliore assez la chaleur.

## 7. Pourquoi ne pas minimiser les vnodes

Les simulations indiquent :

- plus de vnodes ≠ plus de machines ;
- vnodes plus petits → handoffs plus petits ;
- meilleurs bundles pour équilibrer disk + writes ;
- meilleure isolation des hotspots ;
- transitions plus souvent unitaires ;
- possibilité de garder des workers froids comme réserve peu coûteuse.

Le KPI principal devient donc `machines / lower_bound`, pas `vnodes / machines`.
