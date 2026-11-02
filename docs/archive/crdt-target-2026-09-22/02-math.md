# 2. Éléments mathématiques

## 2.1 Espace 96 bits

Tous les IDs vivent dans :

\[
\mathcal I=\{0,1\}^{96}
\]

`VNodeID` est directement cet ID.

Pour une zone :

\[
z=(collection,location)
\]

\[
ID(z)=bits(location)\;||\;bits(collection)[|location|:96]
\]

Les localisations descendantes conservent donc le préfixe de leurs parents.

---

## 2.2 Distance XOR

\[
d(x,y)=x\oplus y
\]

comparée comme un entier 96 bits non signé.

Pour une vue `V` non vide :

\[
Owner(z,V)=\arg\min_{v\in V} d(ID(z),v)
\]

Les IDs actifs doivent être uniques. La capacité, l'hôte et la chaleur n'entrent jamais dans cette équation.

---

## 2.3 Cellule d'un vnode

Définissons :

\[
E_V(v)=\{x\in\mathcal I\mid Owner(x,V)=v\}
\]

### Monotonie d'un ADD

Si :

\[
V\subseteq W
\]

et :

\[
v\in V
\]

alors :

\[
E_W(v)\subseteq E_V(v)
\]

Ajouter des concurrents ne peut qu'enlever des points à la cellule d'un vnode existant.

C'est la propriété fondamentale qui rend les ADD concurrents compatibles avec le CRDT.

Pour un nouveau vnode `J` préparé contre `V` :

\[
E_{V\cup\{J\}\cup B}(J)
\subseteq
E_{V\cup\{J\}}(J)
\]

pour tout ensemble supplémentaire d'ADD `B`.

Donc une préparation calculée sur `V+J` est une **sur-approximation** de ce que `J` pourra finalement posséder après d'autres ADD concurrents.

---

## 2.4 Safe donor-only ADD

Pour un donor `D` :

\[
g(D)=1+\max_{U\in V,\;U\neq D} LCP(D,U)
\]

Un fork `J` choisi à une profondeur :

\[
b\ge g(D)
\]

avec même préfixe jusqu'à `b-1` et bit opposé au fork doit satisfaire :

\[
E_{V\cup\{J\}}(J)\subseteq E_V(D)
\]

La propriété testée est :

\[
Owner(x,V\cup\{J\})\neq Owner(x,V)
\Rightarrow
Owner(x,V)=D
\]

Sous ADD concurrents supplémentaires :

\[
E_{V\cup\{J\}\cup B}(J)
\subseteq
E_V(D)
\]

Le nouveau vnode peut perdre des zones au profit de concurrents, mais il ne gagne pas de zone extérieure à la cellule de base du donor.

---

## 2.5 Regional ADD

Pour un préfixe :

\[
R=p*
\]

un ADD régional n'est valide que si les nouvelles cellules sont contenues dans `R`.

Propriété :

\[
E_{V'}(J)\subseteq R
\]

pour chaque nouveau vnode régional `J`.

Avec des ADD concurrents, ces cellules ne peuvent que rétrécir.

---

## 2.6 Pourquoi REMOVE est différent

Pour un retrait :

\[
V'=V\setminus\{A\}
\]

les cellules des survivants peuvent **grandir** :

\[
E_{V'}(X)\supseteq E_V(X)
\]

Deux retraits concurrents peuvent donc créer une responsabilité finale plus grande que chacune des préparations séparées.

C'est pourquoi le CRDT v1 est **ADD-only**.

---

## 2.7 Complexité

### Owner naïf

\[
O(|V|)
\]

comparaisons de 96 bits.

### Owner via trie binaire/Patricia

Le choix du voisin XOR peut être fait en suivant le bit préféré à chaque niveau.

Profondeur maximale :

\[
96
\]

donc recherche asymptotique bornée par la taille fixe de l'ID, avec mémoire proportionnelle au nombre de vnodes dans une représentation compressée.

### Diff d'un plan

Pour `Z` zones connues et `A` nouveaux vnodes, l'oracle simple :

\[
O(Z\cdot(|V|+A))
\]

est acceptable dans les tests. La production peut indexer sans changer la sémantique.
