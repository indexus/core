# 01 — Résumé exécutif

## Proposition centrale

Indexus utilise un espace d'adressage de 96 bits sans hash cryptographique des zones :

\[
id(zone) = bits(location) \;||\; suffixe(collection)
\]

Un vnode est un point dans le même espace. À une génération de topologie donnée :

\[
owner(z)=\arg\min_{v\in V_{active}} id(z)\oplus id(v)
\]

Cette formule reste l'unique source de vérité pour insert, lookup, scale et fold.

## Pourquoi c'est important

Cette décision donne simultanément :

- un **ownership déterministe** reconstructible à partir des IDs actifs ;
- une localité GPS dans les bits de poids fort ;
- une hiérarchie naturelle parent/enfant exploitable pour `nearby search`, agrégats et progressive loading ;
- une possibilité de créer des vnodes à des adresses choisies pour découper localement la tessellation XOR ;
- un découplage entre **topologie logique** et **placement machine**.

## Les quatre couches

1. **Data geometry** — zones `(collection, location)` dans l'espace 96 bits.
2. **Logical ownership** — nearest XOR sur les vnodes actifs.
3. **Reconfiguration skeleton** — préfixes conservant du headroom, sans être une table d'ownership.
4. **Physical placement** — plusieurs vnodes par machine ; capacité disque/write/network au niveau machine.

## W1 Stable Skeleton

On maintient des cellules de préfixe `R=p*` telles que, idéalement :

\[
Load(R) \le S < C
\]

et au moins un vnode reste actif dans chaque cellule non vide.

Alors toute constellation interne non vide est size-safe :

\[
load(v) \le Load(R) \le S < C
\]

Cela permet généralement des transformations de membership **un vnode à la fois** (`W≈1`). Le nombre stable de vnodes n'est donc pas visé à `M`, mais plutôt :

\[
V_{stable}\approx \frac{C}{S}M
\]

Avec `S≈0.35C`, l'ordre de grandeur naturel est ~2.9 vnodes stables par machine, avant workers chauds.

## Hot path

Sous pression :

1. **MOVE** si le problème est seulement le host physique.
2. **Safe-spawn** dans la cellule privée d'un donor `D` si possible.
3. **Batch safe-spawn** si plusieurs zones chaudes doivent être séparées.
4. **Regional ADD-only** dans le plus petit sous-arbre fermé si `D` devient topologiquement insplittable.
5. Déclarer un **atom** si une seule zone `(collection,location)` dépasse la capacité ou la chaleur d'une machine.

Le hot path privilégie la sécurité et la vitesse ; il accepte de sur-fragmenter.

## Cold path

À froid, des **ballons d'essai** régionaux explorent des topologies et placements meilleurs. Ils n'ont aucune autorité sur le data plane. Ils :

- collectent des agrégats de leur région ;
- proposent quels vnodes garder/supprimer ;
- proposent les machines cibles des futurs anchors ;
- évaluent coût de copie, nombre de machines drainables, pression future ;
- ne committent que via petites transitions régionales revalidées.

Le meilleur ordre observé est :

\[
workers \rightarrow anchors \rightarrow machine\ drain \rightarrow skeleton\ merge
\]

## Handoff

Le pipeline de data plane est :

```text
snapshot → copy → mirror → converge → freeze → READY
```

Une zone `READY` n'est pas encore owner. Pour conserver `owner = argmin XOR(V_active)` sans table d'exception, l'activation se fait au niveau du vnode / composant de nouveaux vnodes quand **toutes** les zones que la nouvelle géométrie capturera sont prêtes.

La capacité physique doit compter :

\[
Owned + Residual + Staging + ReservedIncoming \le C
\]

## Consistance de lecture

Avec :

- séquences monotones ;
- snapshot/mirror sans trou ;
- freeze à `F` ;
- receiver appliqué jusqu'à `F` ;
- activation de génération fenced ;
- ancien donor en `FORWARD_ONLY` après commit ;

la simulation n'a trouvé aucune lecture stale sur 50 000 handoffs générés. Retirer le freeze ou activer avant `F` faisait échouer 10 000/10 000 contre-tests construits.

## Écriture et horizontal scaling

Pour une machine de capacité write `H`, avec `M` machines :

\[
\Lambda \le MH
\]

mais une zone atomique portant une fraction `p_max` des writes impose :

\[
\Lambda \le \frac{H}{p_{max}}
\]

Donc :

\[
\boxed{\Lambda \le \min(MH, H/p_{max})}
\]

Sur les simulations stabilisées 96 bits, les workloads non atomiques atteignent typiquement 98–99.9 % de `M×H` avec assez de granularité vnode. Une zone atomique à 20 % plafonne vers `5H` quelle que soit la quantité de machines.

## Quelques résultats marquants

- Une topologie de ~105 vnodes / 48 cellules / 18 machines compactée **avec placement cible conjoint** a copié ~0.58 M items en médiane contre ~2.01 M si l'on compacte d'abord puis repack : ~3.5× moins.
- Dans un benchmark P2P sans liste globale des hosts, interroger 1–4 petits annuaires distribués par décision suffit à obtenir un balancing très proche d'un oracle omniscient utilisé uniquement comme référence.
- Sur des handoffs concurrents, ignorer le staging/réservation provoquait des dépassements `C` dans 69 % des runs à 4 handoffs, 95 % à 6 et presque 100 % à 8 ; les compter supprimait ces dépassements dans le modèle.
- Le temps de convergence du mirror explose quand `ρ = writes/drain → 1` ; à `ρ ≥ 1`, il ne converge pas.
- Un skeleton plus dense augmente les vnodes mais réduit la taille des handoffs et améliore la flexibilité du packing physique.

## Positionnement

Les briques ont des précédents : Kademlia/XOR, vnodes Dynamo/Riak, handoff/forwarding Riak, transitions explicites Cassandra, load balancing P2P par virtual servers, tries P-Grid, sampling Mercury. La combinaison précise d'Indexus semble distincte, mais cela **ne constitue pas une opinion de nouveauté académique ou brevet** sans recherche bibliographique exhaustive.
