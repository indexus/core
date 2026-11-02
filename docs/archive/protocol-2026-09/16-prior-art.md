# 16 — Prior art et positionnement

> Objectif : situer les idées, pas revendiquer une nouveauté juridique. Une recherche académique/brevet exhaustive resterait nécessaire.

## Kademlia — métrique XOR

**Apporte :** IDs dans un même espace, `d(x,y)=x XOR y`, routage distribué avec petite vue locale, convergence des lookups vers la même clé.

**Différence Indexus :** les clés de zones ne sont pas hashées aléatoirement ; les bits de location sont conservés, et les vnode IDs sont activement choisis pour découper la charge.

Source : Petar Maymounkov, David Mazières, *Kademlia: A Peer-to-peer Information System Based on the XOR Metric*.
https://pdos.csail.mit.edu/~petar/papers/maymounkov-kademlia-lncs.pdf

## Chord — lookup et stabilisation sous churn

**Apporte :** séparation correctness/performance des tables de routage, stabilisation de l'overlay pendant joins/leaves.

**Différence :** ring consistent hash, pas géométrie XOR ni localité géographique préservée.

Source : Stoica et al., *Chord: A Scalable Peer-to-peer Lookup Service for Internet Applications*.
https://pdos.csail.mit.edu/papers/chord:sigcomm01/chord_sigcomm.pdf

## Dynamo — virtual nodes et gossip

**Apporte :** vnodes découplés des machines physiques, membership/gossip, placement de partitions.

**Différence :** tokens/ring et réplication ; pas de safe-spawn XOR local déterministe basé sur la distribution géographique des clés.

Source : DeCandia et al., *Dynamo: Amazon's Highly Available Key-value Store*.
https://www.cs.cornell.edu/courses/cs5414/2017fa/papers/dynamo.pdf

## Riak Core — handoff et forwarding

**Apporte :** vnodes, ownership handoff, états normal/handoff/forwarding ; après un handoff, un vieux vnode peut forwarder les commandes vers le nouvel owner pendant convergence de ring.

**Très proche de :** `FORWARD_ONLY` Indexus après cutover.

Sources :
- https://docs.riak.com/riak/kv/2.1.4/using/reference/handoff/index.html
- https://hex.pm/packages/riak_core_ng/3.1.1/files/src/riak_core_vnode.erl
- https://github.com/basho/riak_core/wiki/Handoffs

## Cassandra — pending ranges et metadata transitions

**Apporte :** séparation entre données déjà streamées et replicas autorisées pour read/write ; pending ranges ; CEP-21 formalise une suite de transitions de placement avec metadata linearizable.

**Très proche de :** receiver shadow/staging, activation seulement après readiness, fencing de topologie.

Sources :
- https://cassandra.apache.org/doc/latest/cassandra/managing/operating/transientreplication.html
- https://cwiki.apache.org/confluence/spaces/CASSANDRA/pages/217391203/CEP-21%2BTransactional%2BCluster%2BMetadata

## Load balancing par virtual servers — Rao et al. / Surana-Godfrey et al.

**Apporte :** déplacement de virtual servers, balancing avec quantité limitée d'information, directories / échantillonnage distribués, comparaison à un optimum centralisé.

**Très proche de :** `ResourceOffer`, MOVE P2P et recherche de machines légères sans état global.

Sources :
- Ananth Rao et al., *Load Balancing in Structured P2P Systems*, IPTPS 2003. https://people.eecs.berkeley.edu/~istoica/papers/2003/lb-iptps03.pdf
- P. Brighten Godfrey et al., *Load Balancing in Dynamic Structured P2P Systems*, INFOCOM 2004 (référence listée sur https://people.eecs.berkeley.edu/~istoica/pubs.html)

## P-Grid — trie binaire auto-organisé

**Apporte :** prefix tree distribué, adaptation self-organizing à la distribution des données, décisions locales.

**Différence fondamentale :** le `path` d'un peer est directement son ownership. Dans Indexus, le skeleton/prefix n'est jamais owner ; seul nearest XOR sur les IDs actifs décide.

Source : Aberer et al., *P-Grid: A Self-organizing Structured P2P System*.
https://www.researchgate.net/publication/278640854_P-Grid

## Mercury — range queries et load balancing par sampling

**Apporte :** conservation d'un espace ordonné au lieu de hashing aléatoire, range queries, sampling distribué pour load balancing.

**Proximité :** valorise les sémantiques de clé au lieu de les détruire par hash ; approche sampling/local state.

Source : Bharambe, Agrawal, Seshan, *Mercury: Supporting Scalable Multi-Attribute Range Queries*.
https://www.cs.cornell.edu/people/egs/cs615-spring06/mercury.pdf

## Ce qui semble distinctif dans Indexus

La combinaison suivante n'a pas été retrouvée telle quelle dans cette recherche ciblée :

1. `location || collection` non hashé dans un espace XOR ;
2. nearest XOR comme ownership unique et déterministe ;
3. safe-spawn d'adresses contraint pour garantir le rayon de changement ;
4. W1 skeleton comme invariant de reconfigurabilité, pas d'ownership ;
5. ballons régionaux spéculatifs + member digest/lease ;
6. placement machine indépendant et P2P via ResourceOffers ;
7. parent zones/aggregates exploités pour nearby/progressive loading ;
8. handoff par zone avec activation de membership cohérente avec XOR.

C'est le **caractère déterministe protégé** qui donne la cohérence de l'ensemble : chaque optimisation choisit des IDs ou des hosts, mais aucune ne modifie la définition de `owner()`.
