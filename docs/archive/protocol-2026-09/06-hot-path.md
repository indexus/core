# 06 — Hot path : scale local déterministe

## 1. Détection

Une pression peut venir de :

- disque machine ;
- write rate machine ;
- CPU/network ;
- vnode individuel trop chaud ;
- croissance projetée de cellule skeleton.

La machine est le capteur physique ; le vnode / la région XOR est l'acteur géométrique.

## 2. Ordre de décision

```text
machine pressure
  ↓
MOVE possible sans changer XOR ?
  ↓ oui            ↓ non / vnode intrinsèquement chaud
MOVE host           donor hot planner
                         ↓
                  safe donor-only ADD
                         ↓ insuffisant / safe-atom
                  regional ADD-only
                         ↓
                  atom detection
```

## 3. Safe-spawn donor-only

Pour `D` :

\[
g(D)=1+\max_{U\neq D}LCP(D,U)
\]

Dans une skeleton cell fermée, le calcul peut être limité aux membres de la cellule car l'extérieur diverge avant son préfixe.

Créer `J` avec :

\[
J[0:b]=D[0:b],\quad J[b]\neq D[b],\quad b\ge g(D)
\]

Alors :

\[
E_{new}(J)\subseteq E_{old}(D)
\]

Donc `externalSteal=0`.

## 4. HotTrie et batch

Le planner utilise les agrégats `items`, `bytes`, `write_fast`, `write_slow`, `growth` et recherche un petit arbre de splits, top-down.

Objectif : réduire la pression projetée avec le moins de workers utiles, sans exiger que les forks soient tous à la même profondeur.

Plusieurs vnodes peuvent être préparés en un batch logique ; le transfert physique reste un éventail depuis le donor actuel.

## 5. Safe-atom topologique

Même si deux zones ont des IDs différents, elles peuvent devenir inséparables par un fork garanti donor-only si elles ne diffèrent qu'avant `g(D)` et ont le même suffixe exploitable ensuite.

Fallback : agrandir au plus petit sous-arbre fermé permettant un `Regional ADD-only`.

La garantie devient : aucun vol **hors région**, plutôt que seul `D` perd des zones.

## 6. Atome absolu

Même `(collection, location)` → même ID.

Si :

\[
items(zone)>C
\]

ou :

\[
writes(zone)>H
\]

aucune quantité de vnodes XOR ne peut la diviser. Le système doit signaler `ATOMIC_OVERLOAD` et utiliser subshard / réplication / autre clé.

## 7. Capacité write obtenue après handoff

Provisionner une machine ne donne pas immédiatement `+H`. Elle devient utile à mesure que des vnodes y sont déplacés et activés.

Le scaling dynamique est donc en escaliers :

```text
provision → snapshot/mirror → commit vnode A → +ΔH
                           → commit vnode B → +ΔH
```

## 8. Bound write fondamental

Si une zone représente `p_max` du trafic :

\[
\Lambda_{max}\le\min(MH,H/p_{max})
\]

Le hot planner ne doit pas ajouter indéfiniment des machines lorsqu'il atteint la borne atomique.
