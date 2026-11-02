# 10 — Simulateur et oracles théoriques

## 1. Principe : deux mondes explicitement séparés

### `ProtocolState`

Visible aux décisions de production :

- machine locale ;
- vnodes locaux ;
- routing table ;
- summaries régionaux explicitement fetchés ;
- ResourceOffers découverts ;
- participant ACKs / leases.

### `OracleState`

Visible uniquement au banc d'essai après décision :

- toutes les machines ;
- tous les vnodes ;
- assignation globalement optimale ;
- meilleur target exact ;
- lower bounds.

En `P2P_STRICT`, toute fonction de décision qui lit `OracleState` doit déclencher une erreur de test.

## 2. Moteur événementiel

Le simulateur recommandé est event-driven plutôt que tick-only pour les invariants critiques.

Événements :

```text
WRITE_ARRIVAL
READ_ARRIVAL
MATERIALIZE
SPAWN_PROPOSAL
RESOURCE_OFFER
RESERVE
SNAPSHOT_START
COPY_CHUNK
MIRROR_APPLY
FREEZE
TOPOLOGY_INTENT
ACTIVATE
FORWARD
GC_RESIDUAL
MACHINE_FAIL
NETWORK_PARTITION
BALLOON_TRIAL
LEASE_ACQUIRE
LEASE_EXPIRE
```

## 3. Modèle de zone

Utiliser les 96 bits réels de `location || collection`. Les datasets peuvent garder un nombre limité de zones distinctes tout en utilisant le véritable encodeur.

Chaque zone :

```text
items
bytes
write rate/process
read rate/process
parent/children
seq
```

## 4. Modèle machine

Paramètres indépendants :

- `C_items`, `C_bytes` ;
- `H_writes` ;
- `R_reads` ;
- `B_network_out/in` ;
- coût staging/write amplification ;
- latency distributions ;
- provisioning delay.

## 5. Oracles théoriques

### Lower bound machines

Pour ressources additives :

\[
M_{LB}=\max_j \left\lceil TotalResource_j/Capacity_j \right\rceil
\]

### Write atom bound

\[
\Lambda\le H/p_{max}
\]

### Stable vnode lower bound

\[
K_{LB}(R)=\max(
\lceil Items(R)/S_{items}\rceil,
\lceil WriteSlow(R)/S_{write}\rceil,
\ldots)
\]

### Exact XOR decision-tree oracle

Pour petites instances, rechercher le plus petit Patricia decision tree dont chaque feuille respecte le budget :

\[
Solve(Z,b)=1
\]

si la feuille est admissible, sinon :

\[
Solve(Z,b)=\min_{j\ge b}(Solve(Z_{j=0},j+1)+Solve(Z_{j=1},j+1))
\]

Cela mesure `K*_XOR` sans dicter une implémentation de production.

### Physical packing oracle

Pour petites instances : MILP/CP-SAT / exhaustive assignment multi-dimensionnelle.

Pour grandes : BFD multi-resource + local search, uniquement comme benchmark.

## 6. Oracles de transition

Pour petites régions, construire un graphe d'états de membership :

- sommet = set de vnode IDs actifs ;
- arête = micro-transition qui respecte largeur `W`, sur-allocation `E`, hard caps ;
- coût = bytes moved + fanout + remigration + risk.

Utiliser Dijkstra/A* afin de mesurer la largeur minimale ou le coût minimal d'une transformation.

## 7. Propriétés à logger

Chaque décision doit enregistrer :

```text
DecisionEvidence {
  local_sources
  regional_sources
  sampled_sources
  forbidden_oracle_reads = 0
}
```

Le simulateur peut ensuite vérifier que le protocole est réellement P2P et pas seulement présenté comme tel.
