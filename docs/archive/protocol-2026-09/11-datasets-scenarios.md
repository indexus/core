# 11 — Datasets et scénarios de test

Chaque famille doit avoir plusieurs seeds et une version reproductible.

## A. Optimistic

Objectif : mesurer l'overhead minimal du protocole.

- locations quasi uniformes ;
- collections équilibrées ;
- tailles de zones étroites ;
- write/read diffus ;
- aucune zone >1 % des writes ;
- network rapide ;
- `ρ_mirror < 0.3` ;
- machines homogènes ;
- faible churn.

Questions :

- atteint-on ~`M×H` ?
- coût vnode/mesh ?
- convergence vers `M_LB` et `V_stable` ?

## B. Normal

Objectif : approximer un dataset géographique réel.

- densité monde très skewée (grandes villes, régions vides) ;
- longue traîne Pareto des tailles ;
- plusieurs collections au même GPS ;
- hotspots modérés avec durée minutes ;
- croissance et suppressions/TTL ;
- network moyen ;
- quelques machines plus lentes ;
- arrival rate sous la capacité agrégée avec headroom.

Version recommandée : CSV basé sur densité mondiale ou générateur Zipf par geohash.

## C. Pessimistic

Objectif : pousser les coûts opérationnels.

- cluster à 90–95 % de disque ;
- write load à 75–90 % de `MH` ;
- `ρ_mirror` 0.7–0.95 ;
- hotspots qui reviennent périodiquement ;
- plusieurs hotspots corrélés sur des vnodes initialement co-hostés ;
- provisioning lent ;
- workers avec lease ;
- machines hétérogènes ;
- plusieurs handoffs concurrents ;
- annonces `ResourceOffer` légèrement stale.

## D. Adversarial

### D1 — Atomic write hotspot

Une zone = 20 %, 35 %, puis >100 % d'un `H` machine.

Attendu : saturation à `H/p_max`, aucune création infinie de workers.

### D2 — Atomic size

Une zone croît au-delà de `C`.

Attendu : `ATOMIC_OVERLOAD`, pas de reroute mensonger.

### D3 — Moving hotspot faster than handoff

Le hotspot change de branche avant que le mirror soit READY.

Attendu : hot preemption / abandonment propre ; pas de stale activation.

### D4 — `ρ ≥ 1`

Writes d'une zone ≥ drain mirror.

Attendu : `ErrMirrorDiverging`, donor reste owner.

### D5 — Parent MATERIALIZE during freeze

Créer un enfant entre snapshot et commit.

Attendu : mirror avant F ou parked après F via ancestor gate.

### D6 — Nested balloons

Parent et descendant proposent simultanément.

Attendu : un seul lease ; digest stale pour l'autre.

### D7 — Disjoint balloons on same physical host

Topologiquement indépendants mais partageant disk/network.

Attendu : RegionalLease autorise, HandoffScheduler sérialise si budgets insuffisants.

### D8 — Machine crash at every handoff phase

Crash source/target avant snapshot, pendant copy, après F, après intent, après activation, avant residual GC.

### D9 — Stale read routes

Clients avec générations anciennes sur plusieurs cycles de reconfiguration.

Attendu : forwarding puis fresh XOR lookup, aucune old local read.

### D10 — Directory staleness / destination race

Plusieurs donors choisissent le même host à partir d'une offre périmée.

Attendu : réservation atomique destination ; losers retentent.

### D11 — Safe-atom topologique

Plusieurs zones distinctes inséparables après `g(D)`.

Attendu : escalation vers Regional ADD-only.

### D12 — Over-fragmentation

Long pic mobile créant beaucoup de workers puis très longue période froide.

Attendu : convergence `V=O(M)` via balloons et W1 skeleton.
