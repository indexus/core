# Indexus — présentation du protocole

Lecture narrative du pack du 21 septembre 2026. La spec normative reste
[04-protocol-spec.md](04-protocol-spec.md) ; les gates sont dans
[12-validation-gates.md](12-validation-gates.md).

---

Indexus est une base distribuée P2P construite autour d’une idée simple : **la responsabilité d’une donnée est toujours une conséquence déterministe de la topologie**, jamais une décision stockée séparément.

Chaque donnée appartient à une **zone logique** `(collection, location)` représentée par un ID de 96 bits. L’ID conserve volontairement la structure de la donnée : les bits de localisation sont placés en tête, puis complétés par ceux de la collection. Il n’y a pas de hash aléatoire. Deux zones géographiquement proches partagent donc naturellement des préfixes.

Les vnodes vivent dans le même espace de 96 bits. Pour une zone \(z\), son propriétaire est toujours :

$$
\boxed{
owner(z)=\arg\min_{v\in V}
\bigl(id(z)\oplus id(v)\bigr)
}
$$

où \(V\) est l’ensemble des vnodes actifs.

Cette formule ne possède aucune exception. Une machine pleine, un hotspot ou un déplacement de données ne change jamais la définition de l’owner. **On modifie les points présents dans l’espace, pas la règle.**

### Pourquoi ce déterminisme est important

Il n’existe pas de table centrale `range → owner` à maintenir comme seconde source de vérité. Deux participants connaissant le même ensemble de vnode IDs reconstruisent le même ownership.

Cela rend également les transformations vérifiables. Lorsqu’un vnode est trop chargé, Indexus peut planter un nouveau vnode dans sa cellule XOR de façon à garantir que :

$$
E(J)\subseteq E(D)
$$

Le nouveau vnode ne prend alors que des données appartenant déjà au donor `D`. Le scaling consiste donc à **augmenter localement la résolution du mesh**.

Une machine peut également héberger plusieurs vnodes. Déplacer un vnode d’une machine à une autre ne change pas son ID et ne modifie donc aucun ownership. Topologie logique et placement physique sont indépendants.

---

## Un mesh qui s’adapte à la charge

Indexus conserve volontairement davantage de petits vnodes qu’un partitionnement minimal.

Un **W1 Stable Skeleton** maintient des régions suffisamment petites pour qu’elles puissent être recomposées facilement, souvent en ajoutant ou retirant un seul vnode à la fois.

Lors d’un hotspot :

```text
D
↓
D + J1
↓
D + J1 + J2
```

La région gagne de la résolution.

Quand la charge retombe, des **ballons d’essai** explorent localement de meilleures configurations. Ils utilisent les agrégats du mesh pour proposer :

* les workers pouvant disparaître ;
* les vnodes devant rester comme anchors ;
* les cellules pouvant fusionner ;
* les machines sur lesquelles placer les survivants.

Un ballon ne possède aucune autorité. Il propose une direction ; les transformations réelles restent petites, régionales et revalidées avant chaque commit.

Tout cela peut fonctionner P2P : une machine connaît ses ressources, un vnode connaît sa petite région XOR, et un scout collecte à la demande les informations d’un sous-arbre. Une vue globale du cluster n’est pas nécessaire à la correction.

---

## Les transferts restent cohérents

Déplacer une zone suit :

```text
snapshot
→ copy
→ mirror
→ converge
→ freeze
→ activation
→ drop
```

Le donor reste le seul leader pendant la copie.

Les écritures réalisées après le snapshot sont mirrored vers le receiver. Lorsque celui-ci a rattrapé le donor, la zone est brièvement frozen, le receiver confirme avoir appliqué toutes les mutations jusqu’à une barrière \(F\), puis la nouvelle topologie est activée.

Après le cutover, l’ancien donor devient `FORWARD_ONLY`. Une requête utilisant une ancienne vue du mesh peut donc être redirigée proprement vers le nouvel owner.

Pour une zone individuelle, cette construction peut fournir une histoire linéaire :

$$
D:[1\dots F]
\quad\rightarrow\quad
J:[F+1\dots]
$$

sans double write leader.

---

# L’autre caractéristique importante d’Indexus : l’index est visible par le client

Les IDs ne sont pas uniquement utilisés pour distribuer les données. Leur structure hiérarchique peut également représenter l’index.

Une zone peut exposer :

* ses enfants ;
* ses agrégats ;
* son nombre d’items ;
* des bounds ;
* des centroïdes ;
* des sketches ;
* des statistiques spécifiques à l’index.

Le client peut donc parcourir progressivement :

```text
parent
↓
régions intéressantes
↓
enfants
↓
leaves
```

et résoudre à chaque niveau le vnode responsable grâce à XOR.

Cela permet un moteur de recherche **incrémental côté client**.

Le client conserve :

```text
frontier
visited regions
pruned regions
cursors
bounds
results
```

Pour obtenir les 20 résultats suivants, il continue simplement là où il s’était arrêté. Il ne relance pas toute la recherche.

Avec plusieurs collections, il peut même arbitrer dynamiquement :

```text
restaurants : meilleur bound restant = 0.82
events      : 0.91
shops       : 0.58
```

et consacrer sa prochaine requête uniquement à `events`.

La recherche distribuée devient donc progressivement pilotée par le client plutôt qu’un gros fan-out serveur systématique.

---

## La vue du client peut être stale sans être inutile

Le client peut cacher une représentation logique de l’arbre avec des TTL et des versions.

Pendant ce temps, les machines et vnodes peuvent bouger.

La vue logique :

```text
parent
├── A
├── B
└── C
```

reste exploitable même si le placement physique a complètement changé.

Lorsqu’une région est revisitée, elle est rafraîchie. La vue client **converge à la demande** vers l’état récent.

Les agrégats parents eux-mêmes n’ont pas nécessairement besoin d’être autoritaires. Ils peuvent être reconstruits bottom-up :

$$
Count(P)
=
Direct(P)+\sum_i Count(child_i).
$$

Si le client possède des contributions plus fraîches des enfants, il peut corriger son propre parent localement.

Ainsi, une grande partie de l’index devient **reconstructible**, plutôt que fortement synchronisée en permanence.

---

# Ce qu’Indexus essaie finalement d’être

Indexus n’est pas seulement une DHT ni simplement une base vectorielle.

L’ambition qui ressort du protocole est plutôt :

> **un runtime P2P pour des index distribués, hiérarchiques et adaptatifs, dont l’ownership reste déterministe malgré les changements continus de charge et d’infrastructure.**

Le cœur fournit :

```text
deterministic ownership
P2P routing
adaptive vnode density
capacity management
handoff
recovery
physical placement
regional compaction
```

Puis différents types d’index peuvent définir leur propre géométrie :

```text
Geo
Vector / SPFresh-like
Cube / OLAP
Time-series
...
```

Le type d’index décide comment splitter, agréger, pruner et rechercher. Indexus prend ensuite en charge la distribution.

La propriété à protéger est donc moins « XOR pour XOR » que :

$$
\boxed{
\text{une géométrie logique structurée}
+
\text{un ownership déterministe}
+
\text{une topologie adaptative}
}
$$

XOR est particulièrement adapté parce qu’il permet à cette géométrie d’être simultanément **adressable, hiérarchique, P2P et localement reconfigurable**.
