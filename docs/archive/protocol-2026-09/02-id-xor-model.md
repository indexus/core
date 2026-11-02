# 02 — IDs, métrique XOR, parent/enfant et recherche progressive

## 1. Espace commun de 96 bits

Tous les objets topologiques vivent dans le même espace :

\[
\mathcal X = \{0,1\}^{96}
\]

### Zone

Une zone est `(collection, location)`.

- alphabet BASE64 Indexus : `0-9 A-Z a-z - _` ;
- 1 caractère = 6 bits ;
- collection pleine = 16 caractères = 96 bits ;
- location = geohash BASE64 de longueur variable.

Pour `p` caractères de location :

\[
id(z)=location[0:6p] \;||\; collection[6p:96]
\]

Il n'y a pas de hash de l'item.

### Vnode

Le nom 16 caractères du vnode est directement décodé en 96 bits :

\[
id(v)=Decode(name(v))
\]

Une fois publié, le vnode n'a pas besoin d'une propriété « path owner » additionnelle. Son ID suffit pour l'ownership.

## 2. Ownership

Distance :

\[
d(a,b)=a\oplus b
\]

comparée comme entier big-endian / lexicographiquement par octets.

À génération active `g` :

\[
owner_g(z)=\arg\min_{v\in V_g} d(id(z),id(v))
\]

Unicité : en cas de collision exacte de vnodes, la topologie doit refuser l'ID dupliqué ; le tie-breaker n'est donc pas un mécanisme normal d'ownership.

## 3. Localité par préfixe : garantie utile

Si deux IDs partagent `q` bits de préfixe :

\[
x\oplus y < 2^{96-q}
\]

Si un troisième ID diverge avant `q`, au bit `r<q`, alors son XOR contient un bit de poids plus fort que n'importe quelle différence située après `q`.

Conséquence : **partager un long préfixe est une garantie forte de proximité XOR**, pas seulement une heuristique.

Comme les bits GPS sont devant :

- enfants d'une zone partagent le préfixe de leur parent ;
- zones géographiquement proches restent groupées haut dans le trie ;
- collections différentes au même GPS ne se séparent qu'après les bits GPS.

## 4. Parent/enfant : ce qui est garanti et ce qui ne l'est pas

Garanti :

- un enfant GPS partage tous les bits de location de son parent ;
- deux sœurs partagent le préfixe de leur ancêtre commun ;
- le trie des IDs peut donc agréger naturellement par zones GPS.

Non garanti :

```text
owner(parent) == owner(child)
```

Dans un mesh dense, parent et enfants peuvent avoir des owners XOR différents. Le parent doit donc contenir des `child markers`, pas être interprété comme un dossier physique possédant tout le subtree.

## 5. Nearby search

La construction non hashée fournit un avantage par rapport à une DHT aléatoire : les premières différences de bits ont un sens spatial.

Un algorithme client peut :

1. encoder sa zone cible à une précision GPS choisie ;
2. lookup le parent / aggregate de cette cellule ;
3. ouvrir progressivement les enfants pertinents ;
4. utiliser la métrique XOR pour ordonner les régions voisines et contacter les vnodes responsables.

Le nearby search ne signifie pas que XOR est une distance géodésique exacte. Il signifie que le **préfixe de geohash domine la distance XOR**, donc la hiérarchie spatiale est conservée suffisamment pour diriger une exploration progressive.

## 6. Progressive loading

Une lecture peut commencer par une zone haute :

```text
world / region / city / neighborhood / leaf
```

Chaque niveau peut stocker :

- compteurs agrégés ;
- centroids / résumés ;
- child markers ;
- limites ou statistiques utiles au pruning.

Le client reçoit d'abord une réponse grossière, puis descend uniquement dans les branches nécessaires. Les owners des enfants sont recalculés par XOR à la génération de topologie active.

Ce mécanisme est particulièrement intéressant pour une DB vectorielle / géographique : une requête peut combiner `nearby`, scores d'agrégats et raffinement progressif au lieu de fan-out immédiatement vers toutes les feuilles.

## 7. Atomicité d'une zone

Tous les items de la même `(collection, location)` ont le même ID. XOR ne peut donc jamais les répartir entre plusieurs owners.

C'est une limite fondamentale :

\[
load(zone)>C \quad\text{ou}\quad writes(zone)>H
\]

nécessite un subshard de niveau inférieur, de la réplication ou une modification de la clé logique. Ajouter plus de vnodes 96 bits ne peut pas résoudre cet atome.
