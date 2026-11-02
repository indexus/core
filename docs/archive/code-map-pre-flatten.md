# Carte du code Indexus Core — briefing cleanup

> Périmé. `domain`, `encoding`, `core` et `internal/indexus` n’existent plus.
> L’arborescence actuelle est dans [layout.md](layout.md).

Document de navigation pour un autre modèle. **Ne pas supprimer `domain`.** Le vrai clash à traiter est **`internal/indexus` (noyau protocole) vs `core` (adaptateur mesh)**, plus les **doublons de géométrie / handoff** entre `encoding`, `domain` et `internal`.

Repo : `github.com/indexus/go-indexus-core`  
Module Go : `github.com/indexus/go-indexus-core`  
Branche de travail typique : `protocol/gated-rebuild`

---

## 1. Ce que le produit *est*

Indexus indexe des **items** dans des **collections** adressées par un **location BASE64** (GPS / espace). Un nœud (`core.Node`) est aujourd’hui **1 process = 1 vnode = 1 machine**.

Loi d’ownership (non négociable) :

```text
owner(z) = argmin XOR(z, V_active)
```

Jamais une range map, jamais la capacité, jamais la heat. Un planner peut se tromper : `ValidatePlan` recalcule XOR. W1 et balloons sont `ErrNotWired`.

---

## 2. Graphe d’imports (loi actuelle)

```text
encoding  →  domain.Encoder
     ↓
idspace   →  topology
     ↓           ↓
   zone       handoff  ←  capacity
                 ↓
              planner  (TopologyPlan only ; n’importe PAS handoff ni core)
                 ↓
              core.Node   (adaptateur mesh)
                 ↓
     http/p2p + http/monitoring + peer + storage + worker + app/*
```

Flèches **interdites** :

- `planner` → `handoff` ou `core`
- `internal/*` → `core`
- un planner qui mute `V_active` (seul `topology.CAS` / `core.commitActivation` le fait)

`internal/` ne peut pas être importé hors de ce module (règle Go). Donc le noyau protocole n’est **pas** une librairie publique.

---

## 3. Inventaire des packages (ce qui rentre où)

### 3.1 Données et mesh historique — **à garder**

| Package | Rôle | Public ? | Notes cleanup |
|---|---|---|---|
| **`domain`** | Types + structures de **données** : `Item`, `Collection`, `Tree`, `Set`, `Abelian` (CRDT), `Queue`, `Cache`, `BST`, `Key`, `Contact`/`Peer`, `Storage` interface, `Encoder` interface, `Ownership`/`Delegation` (marqueurs GPS parent→enfant **dans l’arbre**, pas XOR). | Oui | **Pas un candidat de suppression.** C’est le payload et l’arbre. |
| **`encoding`** | BASE64 6 bits/char, `MergeEncodings` location\|\|collection, `PreferNear*`, `StaticOwner`, `VSet`, géométrie 96 bits. | Oui | **Doublon** avec `internal/indexus/idspace` + `encoding/geometry.go`. Source historique encore utilisée par HTTP/peer/core. |
| **`core`** | **`Node` vivant** : ingress, feed queue, placement XOR, membership, read, leave, WAL restore, autoscale process-spawn, handoff mesh (`Transfer`/`Copy`), snapshot S3/dir. | Oui | Adaptateur. Trop gros. Contient encore de la logique protocole qui devrait seulement *appeler* `internal`. |
| **`peer`** | Client HTTP vers un autre nœud (`NewContact`, Ping, Transfer, Get, New…). | Oui | Transport. |
| **`http/p2p`** | Serveur HTTP P2P. `Service` = méthodes de `core.Node`. | Oui | |
| **`http/monitoring`** | `:19000` ops (ownership, queue, leave, autoscale snapshot). | Oui | |
| **`storage`** | WAL fichier + `memory` + DirStore/S3 snapshots. Implémente `domain.Storage`. | Oui | |
| **`worker`** | Tick Observe/Refresh/Update/Feed + `AutoscaleTick`. | Oui | |
| **`auth`** + **`issuer`** | Certs Ed25519, tokens client, `/v1/scale` spawn EC2 ou process local. | Oui | Hors protocole XOR. |
| **`logging`**, **`traffic`** | slog, compteurs RPC. | Oui | |

### 3.2 Noyau protocole neuf — **`internal/indexus`**

C’est le « vrai » cœur spec actuel. Rien ici ne parle HTTP.

| Sous-package | Rôle | État |
|---|---|---|
| **`idspace`** | `ID [12]byte`, XOR, LCP, `ZoneID`, `GuardBit`, `ForkID`, `Prefix`. | Source de vérité XOR. |
| **`topology`** | `View`, `Owner()`, `Delta`, `Apply`, `CAS`, `Trace` FORWARD_ONLY. | Source de vérité membership. |
| **`capacity`** | Facade `Account` autour de `domain.Machine` (4 buckets ≤ C). | Thin wrapper. |
| **`zone`** | Gate freeze/park, séquence, store snapshot (interface). | |
| **`handoff`** | Move snapshot→mirror→READY, DAG bottom-up, `ActivationComponent`, intent, recover `RoleFromView`. | READY ≠ owner. |
| **`planner`** | HotTrie, Regional ADD, MOVE host, `ValidatePlan`, autoscale `EvaluateMachine`. W1/Balloon = `ErrNotWired`. | Ne mute pas `V_active`. |
| **`modelcheck`** | Machine d’état in-memory (crash/restart, interleavings). Tests only. | |
| **`internal/testoracle`** | Oracle XOR lent (pas d’index production). Tests only. | |

Wiring actuel dans `core` : `Node.machine`, `Node.capacity`, `Node.topo`, `Node.forwarding`, `Node.component`, `Node.gate` + `evaluateScaleDecision` → `ValidatePlan` → `BuildActivationComponents` → `SpawnTags`.

### 3.3 Binaires et simu — **comment on lance**

| Chemin | Commande / rôle |
|---|---|
| **`app/node`** | **Vrai nœud.** `go run ./app/node` (flags `-p2p`, `-monitoring`, `-storage`, `-bootstraps`, `-autoscale`, `-issuer`…). Construit `core.Node`, `peer.NewContact`, `storage`, HTTP p2p+monitoring, `worker`. |
| **`app/simulation`** | **Simu in-process.** HTTP de contrôle `:2100`. Crée plusieurs `core.Node` dans un `mockup.Network` (pas de TCP inter-nœuds). Même `core.Node` que la prod. |
| **`app/simulation/mockup`** | Réseau fake, latence, drop Transfer, tests e2e/partition/join. |
| **`app/issuer`** | Autorité de mesh + spawn (`-scale`, launch template ou `scripts/local/spawn.sh`). |
| **`scripts/local/mesh_up.sh`** | Mesh localhost : issuer + bootstrap autoscale. |
| **`scripts/deploy/`** | AWS Terraform + userdata. |
| **`encoding/*_sim_test.go`** | Sims géométrie/spawn **sans** `Node` (tests Go). |
| **`internal/indexus/modelcheck`** | Spec machine, pas un cluster. |

Simulation ≠ second moteur : **c’est `core.Node` + transport mock**.

---

## 4. Le clash `internal` vs `core` (sujet du cleanup)

Deux « cœurs » coexistent :

| Question | `internal/indexus` | `core` |
|---|---|---|
| Qui est owner ? | `topology.View.Owner` / `idspace.Owner` | `placement.go` `xorOwnerContact` + encore `domain.Collection.owned` (délégations GPS) |
| Membership | `topology.Store` + digest + génération | BST `registered` / `acknowledged` / `routing` (contacts réseau) + `topologyView()` reconstruit un `View` **à la volée** depuis les peers |
| Handoff bytes | `handoff.Move` + `domain.ZoneHandoff` | `core/handoff.go` Transfer/Copy, `copying` map, snapshots |
| Capacité | `capacity.Account` → `domain.Machine` | `resources.go`, flags items-limit, autoscale process |
| Scale | `planner.EvaluateMachine` | `autoscale.go` spawn process (FROZEN comment) + `autoscale_node.go` tags PreferNear |
| IDs | `idspace.ID` | `[]byte` partout, `encoding.BASE64.Decode(name)` |

Conséquences :

1. **`topologyView()` n’est pas un store persistant unique** : à chaque appel on `NewView` + `Add` self + registered. Digest/génération peuvent diverger du `Node.topo` utilisé au CAS.
2. **Deux notions d’ownership** : XOR vnode (`V_active`) vs **arbre de délégation** dans `domain.Collection` (`owned` / `Handoff` peer name). Le mesh historique split des locations GPS ; le protocole neuf split des vnodes XOR. Les deux sont encore dans le chemin write (`delegatedCover` vs `Owner`).
3. **`domain` a reçu des types protocole** (`Machine`, `VNode`, `ZoneHandoff`, `Activation`, `Hierarchy`) qui **sont le runtime de `internal`**, pas le modèle collection. Ça donne l’impression que `domain` est le noyau — ce n’est vrai que pour Item/Tree.

### Ce que `domain` n’est **pas**

`domain` n’est pas remplaçable par `internal`. Sans `domain` : plus d’items, plus d’arbre, plus de CRDT, plus de queue d’ingress, plus d’API HTTP.

À ne **pas** fusionner dans `internal` : `Collection`, `Item`, `Tree`, `Set`, `Abelian`, `Queue`, `Contact`.

Candidats à **sortir de `domain` vers `internal`** (déjà partiellement copiés) :

- `domain/machine.go` (déjà wrappé par `capacity`)
- `domain/handoff.go` (`ZoneHandoff` pipeline) — utilisé par `internal/indexus/handoff`
- `domain/vnode.go`
- `domain/hierarchy.go` (markers ; overlap `zone` + DAG)

---

## 5. Doublons géométrie (encoding vs idspace)

| Opération | Ancien | Nouveau |
|---|---|---|
| 96-bit zone id | `encoding.ZoneKeyID` | `idspace.ZoneID` (appelle encoding) |
| vnode name ↔ ID | `encoding.DecodeVnodeID` / `BASE64.Encode` | `idspace.DecodeName` / `EncodeName` |
| owner | `encoding.StaticOwner` | `idspace.Owner` + `View.Owner` |
| XOR compare | `encoding.XOR` + bytes | `idspace.XORCompare` |
| V_active | `encoding.VSet` | `topology.View` |

`core/zonekey.go` délègue déjà à `idspace`. Le HTTP et `peer` parlent encore `[]byte` + names BASE64.

---

## 6. `core.Node` — fichiers et responsabilités

Le nœud **est** l’application. Cleanup = amincir, pas le delete.

| Fichier | Quoi |
|---|---|
| `node.go` | Struct, `NewNode`, IDs, machine/capacity/topo/forwarding/gate |
| `settings.go` | Ports, name, timeouts, delegation size |
| `ingress.go` | `New`/`Delete`/`Feed` queue |
| `placement.go` | Insert XOR + délégation GPS + forward |
| `read.go` | Get / GetMultiple / children |
| `membership.go` | Ping, registered, acknowledged, routing BST |
| `join.go` | Client-ready |
| `update.go` | Pull parent stubs / aggregates |
| `rebalance.go` | Legacy load-split + heat |
| `handoff.go` | Transfer/Copy mesh |
| `leave.go` | SoftLeave drain |
| `storage.go` | Snapshot/Restore WAL |
| `zone_snapshot.go` | Snapshot immuable S |
| `object_store.go` | Dir/S3 |
| `autoscale.go` | Controller spawn **process** |
| `autoscale_node.go` | Choix planner → PreferNear tags |
| `scale_plan.go` | `ValidatePlan` + `SpawnTags` |
| `repair.go` | Residual GC, `commitActivation` CAS |
| `monitoring.go` | Stats pour HTTP |
| `resources.go` | Limites process |
| `checkpoint.go` | Checkpoints |
| `element.go` | Job queue |

Interfaces implémentées par `Node` : `http/p2p.Service`, `http/monitoring.Service`, `worker.Service`, `domain.Contact`.

---

## 7. Lancer les choses (pour un prompt d’exécution)

**Tests kernel (preuves, pas benches) :**

```bash
go test ./internal/indexus/... ./internal/testoracle/ ./domain/ ./encoding/ ./core/
```

**Vrai nœud local :**

```bash
go run ./app/node -name <16char> -p2p 21000 -monitoring 19000
# mesh :
./scripts/local/mesh_up.sh
```

**Simulation HTTP (plusieurs Node in-process) :**

```bash
go run ./app/simulation -port 2100
```

**Sims géométrie seules :** `go test ./encoding/ -run Sim`

**Soak modelcheck :** `INDEXUS_SOAK=1 go test ./internal/indexus/modelcheck/ -run TestSoak -timeout 40m`

W1 / balloons : ne pas câbler.

---

## 8. Axes de cleanup recommandés (pour l’autre modèle)

Ordre sûr. Un axe = un PR. Ne pas recoder le freeze/mirror R10. Ne pas inventer d’exception XOR. Ne pas câbler W1.

### Axe A — Nommer le clash (doc + imports) — pas de move massif

- Traiter `core` comme **`mesh` / adapter** dans les commentaires et le prompt.
- Traiter `internal/indexus` comme **kernel**.
- `domain` = **data plane** (Item/Collection/Tree) + interfaces (`Contact`, `Storage`, `Encoder`).

### Axe B — Une seule géométrie XOR

- Tout owner path mesh passe par `idspace` / `topology.View` (déjà commencé : `zoneKeyID`, `topologyView`).
- Arrêter d’ajouter des helpers dans `encoding/geometry.go` sauf wrapping.
- Garder `encoding.BASE64` (alphabet, PreferNear **names**, HTTP).

### Axe C — Un store topology, pas un View jetable

- `Node.topo` = autorité. `topologyView()` doit **lire** le store (plus `NewView` à chaque fois) **ou** CAS doit aussi mettre à jour registered names.
- Recovery : `RoleFromView(topo.Current(), z, me)` déjà dans `handoff/recover.go`.

### Axe D — Types protocole hors de `domain`

- Laisser `Item`/`Collection`/`Tree` dans `domain`.
- Déplacer *conceptuellement* (ou documenter) `Machine`/`ZoneHandoff`/`VNode` comme runtime kernel. Aujourd’hui `capacity` et `handoff` les importent : un move physique casse beaucoup de tests. **Préférer type aliases** (`capacity.Usage = domain.ResourceCounters` existe déjà) plutôt qu’un big bang.

### Axe E — Deux ownerships à relier, pas à fusionner à l’aveugle

- XOR vnode = qui **sert** la zone.
- `domain.Handoff` sur l’arbre = **marqueur parent** (child served elsewhere).
- Cleanup : chaque write doit : (1) `View.Owner(id(z))` (2) si ce vnode n’est pas local, forward (3) l’arbre GPS reste pour MATERIALIZE / agrégats / lecture progressive — pas pour décider l’owner.

### Axe F — Ne pas toucher

- `app/node`, `app/simulation` (sauf s’ils cassent après A–E).
- WAL `storage`, CRDT `Abelian`, queue ingress.
- Planner import DAG.
- Benches / W1 / balloons.

---

## 9. Prompt type pour un autre modèle

```text
Repo go-indexus-core. Lis docs/code-map.md.

Objectif: cleanup structurel SANS changer la loi owner(z)=argmin XOR,
SANS câbler W1/balloons, SANS recoder le pipeline freeze/mirror.

Contraintes:
- domain n’est PAS à supprimer (Item/Collection/Tree/Contact/Storage).
- Le clash est internal/indexus (kernel) vs core (adapter mesh).
- planner ne doit pas importer handoff ni core.
- Un seul topology store; pas de NewView jetable pour l’ownership.
- Préférer des PRs petites (un axe A–E à la fois).

Ne commit que si je le demande. Lance go test ./internal/indexus/... ./core/ ./domain/.
```

---

## 10. Fichiers spec utiles

- `internal/indexus/doc.go` — DAG d’imports kernel
- `docs/protocol/README.md` + `04-protocol-spec.md`, `06-hot-path.md`, `07-handoff-read-consistency.md`
- `docs/protocol/17-implementation-roadmap.md` — milestones (W1 après chaos)
- Tests nommés gates 1–27 sous `internal/indexus/**/*_test.go` et `internal/indexus/modelcheck/`
