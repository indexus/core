# 19 — Questions ouvertes

1. **Coût réel d'un vnode.** Combien de RAM, goroutines, indexes, contacts et WAL metadata ? C'est la donnée qui déterminera `S/C` réellement optimal.
2. **Réplication.** Le modèle actuel raisonne principalement sur un owner logique. Comment intégrer RF>1 sans perdre les propriétés de safe-spawn et W1 ?
3. **Witnesses topology.** Quel mécanisme minimal pour leases/intents : Raft régional, quorum register, autre ?
4. **MVCC multi-zone.** Faut-il offrir un snapshot cohérent pour les progressive/nearby reads ou l'eventual aggregate suffit-il ?
5. **Hot atom subsharding.** Quel suffixe stable ajouter à une zone atomique sans détruire la sémantique géographique ?
6. **Write correlation placement.** Comment apprendre que deux vnodes chauffent ensemble et les anti-affinitiser ?
7. **Summary tree freshness.** Quel compromis entre delta propagation, tick et coût réseau ?
8. **Skeleton empty regions.** Faut-il garder des anchors dans les cellules sans données ou les recréer à la demande ?
9. **Network topology.** Ajouter rack/AZ/cost awareness au placement sans mélanger cela avec l'ownership XOR.
10. **Security/Sybil.** Si le réseau devient réellement ouvert, les IDs choisis volontairement introduisent des enjeux de contrôle de placement ; aujourd'hui le modèle suppose un cluster de confiance.
11. **Nearby metric.** Mesurer quantitativement le rappel/pruning de la stratégie progressive XOR/geohash sur de vraies distributions géographiques/vectorielles.
12. **Optimal balloon search.** Exact DP, beam search, local search ou hybrid selon taille de région ?
13. **Machine drain economics.** Quelle valeur donner au coût de garder une machine supplémentaire versus GB copiés ?
14. **Freeze SLA.** Quelle limite p99 acceptable et quel fallback si un activation component est trop large ?
15. **Formal verification.** Les invariants owner/fence/forward pourraient être modélisés en TLA+/PlusCal ou Alloy avant production.
