# Handoff par zone vs nosync — pessimistic 250k

Date: 2026-09-23

Même commande que `.local/benchmark-scale-pess-250k-nosync.log` :
logical-batch, 250000 items, rates 300/600/900/1200, 1 nœud, scaling
`items-per-vnode=10000`, summaries, latency 50 ms, 2 slots machine.

| | nosync (région) | zone-handoff |
| --- | ---: | ---: |
| classification | bug / unresolved (audit en fin) | `bug` |
| ACK | 245434 | 27151 (replay lent 36029) |
| rejected | 4566 | 193607 (replay 183150) |
| flush_max | 6830 ms | 3457 ms (puis 2714 ms) |
| vnodes / machines / spawns | 18 / 9 / 17 | 3 / 2 / 1 |
| durée wall | ~1749 s | ~2476 s (replay inclus) |
| zones basculées / total | n/a | 12274 / 13630, join encore `moving` |

Le premier split (~t=37 s, ~2200–5000 zones) ne termine pas : ACK tombe à
~30/s, la file sature, `install-zone` expire (`context deadline exceeded`).
Le scaler reste à 3 vnodes. L’audit signale des ACK manquants ; le grant
n’est pas installé (join bloqué), donc l’inventaire n’est pas une preuve de
perte une fois le drain clos.

Preuves : `.local/benchmarks/scale-pess-250k-zone-handoff/` et le log nosync.
Les tests mesh/cluster/causal/modelcheck du handoff par zone passent ; ce
banc montre que FreezeLevels par lots de 64 ne tient pas un MigrationSet
de plusieurs milliers de zones sous 300–1200/s.
