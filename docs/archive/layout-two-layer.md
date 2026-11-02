# Arborescence Indexus Core

Module Go : `github.com/indexus/go-indexus-core`.
Le package racine s’appelle `indexus`.

Deux couches de code Indexus, plus les adaptateurs.

```text
indexus                  ce que fait un Node
    └── internal/protocol    règles vraies sans nœud, réseau ni disque
```

Loi d’ownership : `owner(z) = argmin XOR(z, V_active)`.
`ValidatePlan` recalcule XOR. W1 et les balloons renvoient `ErrNotWired`.
READY n’est pas un owner. MOVE ne change pas l’identité XOR.

```text
go-indexus-core/
    *.go                         package indexus
    internal/
        protocol/
        modelcheck/
        testkit/
        testoracle/
    peer/
    storage/
    worker/
    issuer/
    auth/
    logging/
    traffic/
    http/
        p2p/
        monitoring/
    app/
        node/
        issuer/
        simulation/
            mockup/
    docs/
        protocol/
        protocol-legacy-e119861/
        plans/
    scripts/
        local/
        deploy/
```

Les dossiers `.data-local/`, `.data-network-local-lab/`, `.ssl/` et `bin/` sont des données de labo local. Ils ne font pas partie du source.

---

## Racine — package `indexus`

Runtime d’un nœud. Il importe `internal/protocol` et réexporte ses types dans `protocol_export.go`, pour que peer, HTTP et les binaires continuent d’écrire `indexus.Item`, `indexus.Node`, `indexus.Owner`.

Le root ne reteste pas les mathématiques XOR. Ses tests vérifient le câblage Node.

| Fichiers | Rôle |
| --- | --- |
| `doc.go`, `interfaces.go`, `errors.go`, `settings.go` | Package, contrats, erreurs, configuration du process |
| `protocol_export.go` | Alias vers `internal/protocol` |
| `node.go`, `node_storage.go` | Process, vnode, disque du nœud |
| `read.go`, `write.go` | Chemin lecture / écriture |
| `membership.go`, `join.go`, `leave.go` | Entrée, sortie, registre des peers |
| `placement.go` | Routage d’une écriture vers le contact XOR le plus proche |
| `copy.go`, `rebalance.go`, `repair.go`, `update.go` | Copie de zone, rééquilibrage, réparation, tick |
| `scale_plan.go`, `autoscale.go`, `autoscale_node.go` | Décision de scale côté nœud et spawn de process |
| `monitoring.go`, `resources.go`, `checkpoint.go` | Stats, ressources, checkpoint |
| `item.go`, `element.go`, `collection.go`, `set.go`, `queue.go`, `cache.go` | Données et CRDT locaux |
| `tree.go`, `aggregate.go` | Arbre GPS, agrégats. Pas d’`Owner()` |
| `hierarchy.go`, `ownership.go` | `ChildMarker` et le marqueur GPS `Handoff`. Ce n’est pas l’owner XOR |
| `zone.go`, `zone_collection.go`, `zone_store.go`, `zone_sequence.go`, `zone_snapshot.go`, `zonekey.go` | Zones qui portent des `*Item`. Elles restent ici parce que le protocole ne connaît pas `Item` |
| `object_store.go` | Objets de zone |
| `sets_envelope.go`, `sets_decode.go` | Enveloppe des sets sur le fil |
| `contact.go` | Contact vu par le nœud |

Tests de câblage : `protocol_gates_test.go`, `node_*_test.go`, `read_test.go`, `write` via `ingress_test.go`, `membership_test.go`, `architecture_test.go`.

---

## `internal/protocol` — package `protocol`

Un seul package. Barrière de compilation : il n’importe pas le root, HTTP, peer, storage, issuer, auth, worker.

`Node` appelle `Owner`, `ValidatePlan`, `Start` / handoff, `EvaluateMachine`. Il ne modifie pas `V_active`, l’état de handoff ni la capacité réservée. Seul `topology.go` assigne `V_active`.

`VNodeID` est l’ID 96 bits. `MachineID` est un type string distinct : un hôte n’est pas une identité d’ownership.

| Fichiers | Rôle |
| --- | --- |
| `id.go`, `xor.go`, `prefix.go`, `fork.go`, `zone_id.go` | ID, XOR, LCP, guard, fork, `ZoneID` |
| `codec.go`, `codec_const.go`, `encoder.go` | Encode / decode BASE64 et placement PreferNear. Pas de seconde géométrie XOR |
| `key.go` | `Key` collection + location, sans méthodes |
| `topology.go`, `topology_cas.go`, `topology_delta.go` | `View`, `V_active`, CAS |
| `vnode.go`, `machine.go` | Cycle de vie du vnode, machine physique, `MachineID` |
| `capacity.go`, `capacity_admission.go`, `capacity_offer.go`, `capacity_reservation.go` | Plafond C, offres, réservations |
| `plan.go`, `plan_validate.go`, `plan_context.go`, `plan_score.go`, `plan_relief.go` | `TopologyPlan`, `ValidatePlan` |
| `hottrie.go`, `regional.go`, `scale.go` | HotTrie, ADD régional, `EvaluateMachine` |
| `serving.go` | Pipeline snapshot → READY, `MoveHost` |
| `handoff.go`, `handoff_state.go`, `handoff_dag.go`, `handoff_component.go`, `handoff_components.go` | Handoff, DAG, activation |
| `handoff_freeze.go`, `handoff_mirror.go`, `handoff_intent.go`, `handoff_abort.go`, `handoff_recovery.go`, `handoff_scheduler.go` | Freeze, miroir, intent, reprise |
| `forwarding.go` | FORWARD_ONLY. Le résidu n’est pas une lecture autoritaire |
| `zone_mutation.go` | `Seq`, `Mutation` |
| `w1.go`, `balloon.go` | `ErrNotWired` |

`protocol_contract_test.go` est le contrat court. `architecture_test.go` verrouille les imports et les identités. Les autres `*_test.go` sont les preuves locales. `INDEXUS_LONG=1` allonge les mêmes règles, il n’en ajoute pas.

---

## `internal/modelcheck`

Machine d’état indépendante du cluster. Elle importe `internal/protocol`, pas le nœud. Elle cherche un état impossible. Elle ne mesure pas la performance.

| Fichier | Rôle |
| --- | --- |
| `world.go` | Monde et invariants |
| `actions.go` | Transitions légales |
| `explore.go` | Exploration bornée |
| `model_test.go` | Parcours court. Long si `INDEXUS_LONG=1`, soak si `INDEXUS_SOAK=1` |

## `internal/testkit`

Helpers de test. Le code de production ne l’importe pas.

| Fichier | Rôle |
| --- | --- |
| `mode.go` | `RequireLong`, `RequireSoak` |
| `seed.go` | `Seed`, `DumpSeedOnFailure` (`seed=` et `step=` en cas d’échec) |
| `eventually.go` | `Eventually` |

## `internal/testoracle`

Oracle XOR lent, générique sur un tableau de 12 octets. Il ne importe ni `indexus` ni `protocol`. Les tests s’en servent pour comparer `View.Owner` à un argmin linéaire.

---

## Adaptateurs

Ils importent le package racine. Ils ne parlent pas à `internal/protocol`.

| Dossier | Package | Contenu |
| --- | --- | --- |
| `peer/` | `peer` | `Contact` dialable : nom, adresse, ID |
| `storage/` | `storage` | WAL et snapshot disque, plus une implémentation mémoire |
| `worker/` | `worker` | File de tâches du process |
| `issuer/` | `issuer` | HTTP qui spawn ou retire des process |
| `auth/` | `auth` | Certificats TLS |
| `logging/` | `logging` | Logger du process (`INDEXUS_LOG_LEVEL`, `INDEXUS_LOG_FORMAT`) |
| `traffic/` | `traffic` | Volume RPC P2P, une ligne INFO périodique |
| `http/p2p/` | `p2p` | RPC entre nœuds |
| `http/monitoring/` | `monitoring` | HTTP d’observation |

---

## `app/`

Binaires. `package main`.

| Dossier | Rôle |
| --- | --- |
| `app/node/` | Process nœud |
| `app/issuer/` | Process issuer |
| `app/simulation/` | Lanceur de simulation |
| `app/simulation/mockup/` | Cluster en mémoire. Hors du `go test` par défaut : `TestMain` sort tout de suite sauf si `INDEXUS_LONG=1` |

---

## `docs/`

| Dossier | Rôle |
| --- | --- |
| `docs/layout.md` | Ce fichier |
| `docs/protocol/` | Spec actuelle : ID/XOR, plans, handoff, MOVE, gates |
| `docs/protocol.md` | Entrée historique vers la spec |
| `docs/protocol-legacy-e119861/` | Spec gelée, commit `e119861` |
| `docs/plans/` | Notes de travail (`zone-authority`, cycle de vie AWS) |
| `docs/code-map.md` | Ancien briefing. Il décrit encore `domain`, `encoding`, `core` et `internal/indexus`, qui n’existent plus |

## `scripts/`

| Dossier | Rôle |
| --- | --- |
| `scripts/local/` | Mesh local : `mesh_up.sh`, `mesh_down.sh`, `spawn.sh`, TLS, probes |
| `scripts/deploy/` | Déploiement |
| `scripts/deploy/terraform/` | Infra AWS |
| `scripts/deploy/scripts/` | Scripts appelés par ce déploiement |

---

## Où chercher un test

```text
preuves du protocole     internal/protocol/*_test.go
espace d’états           internal/modelcheck/
câblage du Node          *_test.go à la racine
cluster                  app/simulation/mockup/   (INDEXUS_LONG=1)
```

`go test ./...` couvre la chaîne courte : ID, XOR, topologie, `ValidatePlan`, HotTrie, régional, activation, capacité, handoff, freeze, hiérarchie, forwarding, MOVE, autoscale, fumée Node. Compter environ 20 secondes.
