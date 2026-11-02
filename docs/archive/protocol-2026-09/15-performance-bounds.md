# 15 — Performances, bornes et limites de stabilisation

## 1. Writes

Capacité machine : `H` writes/s.

Avec distribution `p_z` :

\[
P_m=\sum_{host(owner(z))=m}p_z
\]

\[
\Lambda_{max}=H/\max_m P_m
\]

Comme `max P_m ≥ 1/M` et `≥ p_max` :

\[
\boxed{\Lambda_{max}\le\min(MH,H/p_{max})}
\]

Le premier terme est la scalabilité horizontale idéale ; le second est la limite atomique.

## 2. Vnode resolution

Même si les machines ont assez de capacité totale, de gros vnodes peuvent empêcher le bin-packing disk/write optimal. Le HotPlanner doit donc augmenter la granularité là où le skew l'exige.

Ordre de grandeur empirique : quelques vnodes utiles par machine suffisent souvent sur des charges diffuses, davantage sur multi-hot/skew. Il ne faut pas en faire une constante : le système doit mesurer la pression et créer localement la résolution manquante.

## 3. Machines

\[
M_{LB}=\max(\lceil N/C\rceil,\lceil W/H\rceil,\ldots)
\]

Mais durant handoff : staging/residual/headroom imposent :

\[
M_{operational}\ge M_{LB}
\]

Il est normal de rester 1–2 machines au-dessus du lower bound en régime online puis de repack à froid.

## 4. Stable vnodes

\[
V_{stable}=O(M)
\]

si `S/C` est une constante. Plus précisément :

\[
V_{anchor}\approx (C/S)M^*
\]

Le protocole ne promet pas `V=M`.

## 5. Mirror

Condition nécessaire :

\[
\rho=\lambda_{writes}/\mu_{mirror}<1
\]

La latence de catch-up se dégrade fortement avant même 1 ; scheduler conseillé : éviter de saturer la bande mirror et viser un `ρ` nettement inférieur à 1.

## 6. Handoff physical amplification

Pendant prepare : data existe chez donor et receiver staging.

Pendant post-cutover : receiver owned + donor residual.

Le prix de l'élasticité est donc un **double stockage transitoire**. D'où besoin de réservations et headroom.

## 7. Read guarantees

- point read / zone : peut viser linéarisabilité sous les invariants de handoff ;
- traversal multi-zones : génération topologique cohérente, mais pas snapshot transactionnel sans MVCC supplémentaire ;
- nearby/progressive loading : cohérence selon les agrégats choisis (eventual si les parent counts le sont).

## 8. Stabilisation froide

L'objectif est :

\[
M\rightarrow proche\ de\ M_{LB}
\]

et :

\[
V\rightarrow O(M)
\]

sans sacrifier W1/headroom. Une fragmentation ratio >1 par rapport au lower bound stable est donc attendue.

## 9. Ce qui doit être benchmarké sur le vrai code

- RAM/vnode ;
- goroutines/vnode ;
- file descriptors / sockets ;
- index overhead ;
- routing table overhead ;
- cost of aggregate trie updates ;
- latency de owner lookup ;
- max concurrent handoffs ;
- copy/network amplification ;
- freeze duration p99/p999 ;
- forwarding latency stale route.
