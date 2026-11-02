# Indexus en une page

**ID.** Une zone `(collection,location)` est un point 96 bits : bits GPS devant, collection derrière. Un vnode est un autre point 96 bits.

**Owner.** Toujours :

\[
owner(z)=\arg\min_{v\in V_{active}} id(z)\oplus id(v)
\]

Jamais d'exception capacité.

**Machine.** Porte plusieurs vnodes et les budgets :

\[
Owned+Residual+Staging+ReservedIncoming\le C
\]

**Skeleton.** Maintient des régions préfixes petites avec au moins un site, afin que les changements courants puissent être des ADD/REMOVE unitaires. Le skeleton n'est pas une table d'ownership.

**Hot.** MOVE si seulement le host est saturé. Sinon safe-spawn local, puis batch, puis regional ADD-only. Une zone atomique trop grosse/chaude nécessite subsharding.

**Handoff.** Snapshot → copy → mirror → freeze → READY. Activation membership seulement quand tout ce que le nouveau vnode capturera par XOR est prêt. Ancien donor devient forwarding-only.

**Cold.** Ballons régionaux collectent explicitement les agrégats de leur région et proposent : survivors, suppressions, anchors optionnels, machines cibles, machines à drainer. Beaucoup de trials, peu de commits.

**P2P.** Aucune décision ne possède une vue globale. MOVE utilise ResourceOffers DHT ; balloons connaissent seulement leur région ; leases/digests sont régionaux. Le simulateur garde un oracle global uniquement pour mesurer l'écart.

**Write scaling.** Si la charge est divisible :

\[
\Lambda\approx M H
\]

Une zone atomique de fraction `p_max` impose :

\[
\Lambda\le H/p_{max}
\]

**Pourquoi le déterminisme compte.** Capacity, balancing, progressive search et compaction changent les points ou leurs hosts, mais jamais la fonction owner. Cette séparation réduit fortement les états transitoires spéciaux à raisonner et rend les décisions replayables/testables.
