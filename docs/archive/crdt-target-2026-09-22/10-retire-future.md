# 10. REMOVE, W1 et balloons — futur

Le CRDT v1 est volontairement ADD-only.

## Pourquoi ne pas faire simplement un OR-Set ADD/REMOVE ?

Un REMOVE agrandit les cellules des survivants.

Deux retraits concurrents peuvent donc rendre un vnode responsable de données qui n'avaient été préparées dans aucun plan pris isolément.

Le problème n'est pas la convergence du set.

Le problème est la **préparation des nouvelles responsabilités**.

---

## RetireIntent

Une future version peut publier librement :

```text
RetireIntent(vnode, region, digest)
```

Cet intent n'enlève pas encore le vnode de `V_active`.

Il permet aux balloons/scouts de converger sur un objectif froid.

---

## Retire prepare

Pour la région affectée :

1. calculer les zones qui changeraient d'owner ;
2. identifier leur authority holder courant ;
3. préparer les destinations ;
4. transférer les autorités ;
5. revalider le member digest/région.

---

## Coordination régionale

Le retire peut nécessiter une barrière régionale locale :

```text
no overlapping retire commits
```

Les régions Patricia sont laminar :

- disjointes => commits parallèles ;
- parent/enfant => sérialisation.

Ce n'est pas un quorum global.

---

## Retired tombstone

Seulement après préparation complète :

```text
Retired(vnode)
```

est publié.

La topologie matérielle devient alors :

```text
Activated - Retired
```

avec causalité explicitement vérifiée.

---

## W1

W1 reste un planner de structure lente :

```text
stable cell target S
split durable growth
merge durable coldness
```

Il produit des `RetireIntent`/ADD, jamais des changements directs de topology.

---

## Balloons

Un balloon reste advisory :

```text
future survivors
preferred hosts
machines to drain
estimated copy
```

Il peut être invalidé par un HOT ADD.

La correctness du système ne doit jamais dépendre de l'existence d'un balloon.

---

## Condition pour câbler ces mécanismes

Ne pas activer REMOVE tant que les tests suivants n'existent pas :

```text
concurrent retire same region
parent/child retire conflict
hot ADD during retire prepare
authority changes during retire
partition during retire
crash before/after Retired tombstone
no responsibility expansion without prepared data
```

Le hot path ADD-only doit rester utilisable indépendamment.
