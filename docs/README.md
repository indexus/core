# Indexus Core

La géométrie, la connaissance de topologie et le droit d’écriture sont distincts.

```text
indexus/              le runtime d'un Node
internal/protocol/    les règles qui restent vraies sans nœud, réseau ni disque
internal/causal/      topologie convergente et preuves d’autorité
internal/storage/     autorité locale et transitions durables sur disque
internal/mesh/        échanges, transferts et reprise distribuée
```

`owner(z) = argmin XOR(z, V_active)`. `ValidatePlan` recalcule XOR. READY n'est pas un owner. MOVE ne change pas l'identité XOR. Les stubs W1 ont été retirés ; les plans de balloon restent consultatifs.

```text
go-indexus-core/
    indexus/                 runtime public du Node
    internal/
        protocol/            kernel de correctness
        causal/              topologie CRDT et algèbre des autorités
        storage/             autorité durable, données et reprise
        mesh/                protocole distribué et anti-entropie
        adapter/             HTTP, TLS, issuer, logs
        modelcheck/          machine d'états
        simulation/          réseau contrôlé, disques réels
        benchmark/           datasets, charge, audit et rapports
        testkit/
        testoracle/
    cmd/
        node/  issuer/  benchmark/
    ops/
        local/  deploy/
    docs/
        protocol/            spec courte
        plans/               plans encore ouverts
```

| Dossier | Rôle |
| --- | --- |
| `indexus/` | Items, zones, lectures, écritures, membership, maintenance, autoscale du process |
| `internal/protocol/` | ID, topologie, capacité, plans, handoff, forwarding |
| `internal/causal/` | Topologie CRDT, domaines d’autorité et chaînes de placement |
| `internal/mesh/` | Anti-entropie, copie/miroir, activation et forwarding |
| `internal/storage/` | Données locales durables, fences, certificats et reprise |
| `internal/adapter/` | HTTP, TLS, issuer, logs. Pas une API publique |
| `cmd/` | Binaires |
| `ops/` | Mesh local et déploiement |
| `internal/modelcheck`, `internal/simulation` | On essaie de casser les règles, puis on mesure le coût |
| `../../archives/sandbox/core/docs/archive/` (hors dépôt) | Anciennes spécifications, non normatives |

Lancer un nœud : `go run ./cmd/node serve -config node.json`, après une initialisation explicite avec `init`. Exemple : `ops/config/node.json`. Mesh local : `./ops/local/mesh_up.sh`.

La spec active est dans [protocol/](protocol/). Les invariants nommés et la checklist de preuve sont [protocol/invariants.md](protocol/invariants.md) et [protocol/verification.md](protocol/verification.md). Le contrat de cleanup (R0 + R1, aucun changement de comportement) est [cleanup.md](cleanup.md).

Configuration du runtime durable : [distributed-runtime](protocol/distributed-runtime.md). Bilan historique du nettoyage : [cleanup-review](cleanup-review.md).

Adresse et écriture : [rôle du droit d’écriture](protocol/write-authority.md).

Lectures et disponibilité : [modes de lecture](protocol/read-modes.md).

Version courante : [topologie causale](protocol/causal-topology.md). Mesures isolées du refactor précédent : [refactor-measurements](refactor-measurements.md).

Mesures de la transition : [crdt-transition-measurements](crdt-transition-measurements.md).

Nouvelle vérification : [revue du ZIP CRDT](protocol/spec-review-2026-09-22.md).

Benchmarks incrémentaux : [guide et distributions](benchmarks/README.md), [première campagne mesurée](benchmarks/initial-results.md).

Les noms du runtime reflètent son rôle actuel : `storage.Store`,
`storage.Snapshot`, `storage.Options` et `storage.Open`.
Le transport causal HTTP est dans `internal/adapter/meshhttp` ;
son interface reste `mesh.Transport`. Le chemin réseau `/cluster/mesh`,
les formats persistés et les identités des disques restent identiques.
`indexus/set.go`, `settings.go` et `worker.go` regroupent respectivement
les ensembles, les paramètres et les tâches de maintenance.

Archives documentaires locales : [sandbox](../../archives/sandbox/README.md), dans [les archives du dossier parent](../../archives/README.md).

Build des exécutables de production : [options, commande et tailles mesurées](production-build.md).

Configuration de production : [audit des options et cible de simplification](production-configuration.md).
