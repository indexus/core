# Indexus Core — documentation

La géométrie, la connaissance de topologie et le droit d’écriture sont distincts.
`owner(z) = argmin XOR(z, V_active)`. `ValidatePlan` recalcule XOR. READY n'est
pas un owner. MOVE ne change pas l'identité XOR.

| Dossier | Rôle |
| --- | --- |
| `indexus/` | Runtime d'un Node : items, zones, lectures, écritures, membership, maintenance, autoscale |
| `internal/tree/` | Algèbre des adresses : ID, clés de zone, régions, View/Owner, trie XOR (bibliothèque standard seule) |
| `internal/protocol/` | Capacité, plans, handoff, forwarding : des règles vraies sans réseau ni disque |
| `internal/causal/` | Topologie CRDT, domaines d’autorité et chaînes de placement |
| `internal/storage/` | Données locales durables, fences, certificats et reprise |
| `internal/mesh/` | Anti-entropie, copie/miroir, activation et forwarding |
| `internal/adapter/` | HTTP, TLS, issuer, provisioner, logs. Pas une API publique |
| `internal/modelcheck/`, `internal/simulation/` | On essaie de casser les règles, puis on mesure le coût |
| `internal/architecture/` | Frontières de dépendances entre couches |
| `cmd/` | Binaires : `node`, `issuer`, `provisioner`, `gateway` |
| `ops/` | Configuration d'exemple, mesh local, déploiement |
| `scripts/perf/`, `perf/` | Suite de mesure Go au format `indexus-perf/1` (voir `sdk-js/docs/perf.md`) |

Lancer un nœud : `go run ./cmd/node init -config node.json` une fois, puis
`go run ./cmd/node serve -config node.json`. Exemple : `ops/config/node.json`.
Mesh local : `./ops/local/mesh_up.sh`.

La spec active est dans [protocol/](protocol/README.md). Les invariants nommés et
la checklist de preuve : [invariants](protocol/invariants.md) et
[verification](protocol/verification.md). Le format de bloc du fil :
[wire-block](protocol/wire-block.md).

- Runtime durable : [distributed-runtime](protocol/distributed-runtime.md).
- Adresse et écriture : [rôle du droit d’écriture](protocol/write-authority.md).
- Lectures et disponibilité : [modes de lecture](protocol/read-modes.md).
- Topologie : [topologie causale](protocol/causal-topology.md).
- Build des exécutables : [production-build](production-build.md).
- Configuration de production : [production-configuration](production-configuration.md).
- HTTP/3 : [http3](http3.md).
- Les quatre apps sur un nœud local : [local-experiences](local-experiences.md).
- Stockage sans bbolt, prototype mesuré et décision : [storage/zonelog](storage/zonelog.md).
- Import en masse de lots préparés : [storage/bulk](storage/bulk.md).

Les comptes rendus datés (nettoyages, audits, campagnes de benchmark, revues)
sont archivés hors du dépôt, dans [archives/core](../../archives/core/docs/) ;
les anciennes spécifications dans [sandbox](../../archives/sandbox/README.md).
