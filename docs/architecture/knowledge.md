# Knowledge

**Statut : actuel.** Code : `internal/mesh/knowledge_wire.go`,
`internal/mesh/service.go` (`Handle`), `exchangeKnowledge`, `exchangeWrite` et `exchangePrepared` dans `knowledge_wire.go`,
`internal/storage/causal_data.go` (`MergeCausal`).
Règles : ROUTE-1, KNOW-LAZY, KNOW-FAST, KNOW-CARRY-1, XFER-KEYS-1, GOS-1,
ACT-1 ([registre](../protocol/invariants.md)). Théorie :
[../protocol/linear-knowledge.md](../protocol/linear-knowledge.md).

## Ce que c'est

Knowledge est l'ensemble des faits causaux validés et des preuves qu'un nœud connaît
(`mesh.Knowledge`) :

- `Root`, `Genesis` : le premier vnode et l'identité du cluster ;
- `Delta.Intents`, `Delta.Placements` : les intentions de join, et quel vnode
  tourne sur quel disque ;
- `Delta.Activations` : les vnodes actifs, chacun avec la preuve qu'il a acquis
  une partie de sa cellule (ACT-1) ;
- `Delta.Certificates` : les transferts d'autorité terminés, par région ;
- `Delta.ZoneTransfers` : seulement les transferts de zone qu'une activation
  cite comme preuve ;
- `Delta.Retirements` : les vnodes retirés.

Chaque nœud en tire sa vue (`tree.View` : les vnodes actifs) et son réplica
d'autorité (qui détient quelle région). `WriteTarget` route par cellule XOR dans
cette vue. `ZoneHolder` résout le détenteur d'une zone à partir des grants du
réplica et des lignes de transfert de ce disque.

Les transferts de zone d'un handoff en cours **ne sont pas** dans Knowledge.
Ils restent en lignes sur la source et le receveur (XFER-KEYS-1) : un lot de
bascule ne change donc pas la version de Knowledge.

## Ce qu'il autorise

**Garantie (ROUTE-1).** Recevoir Knowledge n'installe aucune donnée et ne suffit
jamais à autoriser une écriture. Seul l'état durable du disque qui écrit,
vérifié dans sa transaction, permet d'acquitter (AUTH-3).

Les faits de Knowledge **participent** pourtant aux contrôles :

- un certificat consomme un grant ;
- une activation fait entrer un vnode dans la vue ;
- un placement dit sur quel disque un vnode sert.

Un nœud dont Knowledge est en retard route mal, et le disque visé refuse ou
relaie. Il ne peut pas pour autant écrire à tort.

## Versions

La **trame** d'un nœud est son Knowledge encodé en JSON. Sa **version** est le
sha256 de ces octets (`makeKnowledgeFrame`).

Elle est reconstruite quand les faits durables changent, c'est-à-dire quand
`FactsDigest` change. Une vérification de la trame en cache n'attend jamais une
reconstruction en cours (KNOW-FAST) : seule la reconstruction est sérialisée
(`knowledgeWire.build`).

La version change à chaque fait nouveau : intention, placement, activation,
certificat ou retrait. Pendant une montée en charge, elle change donc à chaque
vague de joins.

## Transport entre pairs

Il y a trois chemins, selon la requête.

**1. Les écritures** (`exchangeWrite`, depuis 9590cba et d5e9873). Une écriture
relayée ne porte ni paquet ni référence obligatoire. Elle envoie seulement
`KnownKnowledge`, le hash d'une trame déjà construite, peut-être périmé ou nul,
et demande une réponse compacte (`AsyncKnowledge`). Le receveur vérifie
l'autorité dans la transaction du commit et répond le résultat, le disque qui a
appliqué, et au besoin `KnowledgeStale`. Il ne construit ni n'attache de
Knowledge, pas même sur un refus.

Si l'une des deux parties est en retard, l'appelant lance un échange **en
arrière-plan** (`syncKnowledgeAsync`) :

- au plus un échange par pair, et huit par vnode, nouveaux essais compris ;
- deux tentatives au plus, chacune avec un contexte de 5 s, et une courte
  attente après un échec ;
- à saturation, c'est l'indice qui est abandonné, pas l'écriture.
  `gossip.async_sync_dropped` et `async_sync_failures` les comptent.

L'API d'écriture du nœud (`meshWrite`) passe par ce chemin.

**2. Les étapes d'un lot gelé** (`exchangePrepared`). Le donneur échange les
dépendances causales **avant** de geler un lot. Ensuite, `mirror`,
`stage-zone` et `install-zone` passent en réponses compactes, sans attendre le
porteur de Knowledge. Une dépendance manquante fait échouer le lot : elle ne
s'installe jamais par gossip. Après la fin durable du join, un échange
synchrone dédié garde la barrière de convergence. Les zones installées
acceptent déjà les écritures pendant cet échange.

**3. Tous les autres appels** (`exchangeKnowledge`), y compris le handoff
lui-même, l'inventaire et l'anti-entropie :

```mermaid
sequenceDiagram
  participant A as appelant
  participant B as pair
  A->>A: carryFull(B, V) : porteur, suiveur ou déjà connu
  alt B a confirmé V
    A->>B: requête + référence V
  else A est le porteur de V vers B
    A->>B: requête + paquet complet V
  else un autre appel porte V vers B
    A-->>A: attend la fin de cet appel (≤ 2 s)
    A->>B: référence si B a confirmé V, sinon paquet complet
  end
  B->>B: acceptKnowledge : fusionne avant toute action
  alt référence inconnue de B
    B-->>A: NeedKnowledge
    A->>B: même requête + paquet complet (une fois)
  end
  B-->>A: réponse + AcceptedKnowledge + Knowledge de B si A est en retard
  A->>A: fusionne la réponse ; note que B a V
```

**Garantie (KNOW-CARRY-1).** Sur ce troisième chemin, pour un pair et une
version donnés, un seul appel à la fois transporte le paquet complet. Un appel
concurrent attend la fin du porteur pendant au plus `knowledgeCarryWait`
(2 s), puis envoie une référence si le pair a confirmé la version, ou le
paquet complet sinon. C'est la parade à REM-121 : après un changement de
topologie, chaque appel concurrent portait le paquet entier.

**Mécanisme côté receveur** (`acceptKnowledge`) :

- **Paquet complet de version inconnue** : il est fusionné (`MergeCausal`)
  **avant** que la requête soit traitée. Les fusions d'une même version sont
  dédoublonnées (`mergeOnce`), et l'attente d'une fusion menée par un autre
  appel peut être annulée.
- **Référence inconnue** : refus `ErrDependency` avec `NeedKnowledge`. Ce refus
  n'a aucun effet sur les données, et l'appelant refait l'appel avec le paquet.

**Anti-entropie.** `Service.Sync` échange Knowledge avec un ensemble borné de
partenaires (GOS-1), même sans trafic client.

## Coût, et effet mesuré sur les écritures

Le paquet complet contient tout l'historique (`Knowledge(nil)`, c'est-à-dire
`DeltaSince(nil)`). Il grandit avec le nombre de joins. 96fddfb rapporte des
paquets de 166 Ko, et `metrics.Gossip.KnowledgeBytes` donne la taille
courante.

Jusqu'à 9590cba, une écriture relayée passait par le troisième chemin. Juste
après un changement de version, elle pouvait attendre jusqu'à 2 s la fin d'un
autre appel vers le même pair, puis la fusion du paquet chez ce pair.

**Mesure locale, avant et après.** Le banc est `TestMeasuredJoinWritePath`
(`internal/mesh/join_write_path_measure_test.go`) :

- **Conditions** : 3 nœuds en mémoire, écritures qui entrent par un nœud tiers
  avec `AsyncKnowledge` comme `meshWrite`, un vnode qui rejoint sous charge,
  RTT simulé de 1 ms, aucun coût ajouté au paquet, 32 écrivains, 512 zones,
  3 runs de chaque côté le 24 novembre 2026 ;
- **Avant** : `ec5752b`, soit 742c1db plus les correctifs de revue, sans le
  champ `AsyncKnowledge` ;
- **Après** : d5e9873 plus le nettoyage ;
- **Commande** :
  `INDEXUS_JOIN_MEASURE=1 go test -run TestMeasuredJoinWritePath -v ./internal/mesh`.

| | avant | après |
| --- | --- | --- |
| latence max pendant le join | 2 016–2 023 ms | 302–331 ms |
| p99 pendant le join | 289–1 644 ms | 199–216 ms |
| p50 pendant le join | 5,1–5,3 ms | 6,3–7,5 ms |
| paquets Knowledge complets échangés | 16–46 | 11 |
| premier `install-zone` | 163–177 ms | 168–182 ms |
| première écriture reçue directement par le nouveau vnode | à la fin du join, 1 805–2 321 ms | à la fin du join, 2 259–2 527 ms |

Le plafond de 2 s a disparu, ce qui confirme qu'il venait de l'attente du
porteur. Le nœud d'entrée continue en revanche de passer par la source jusqu'au
certificat de région (voir les pistes).

Ces chiffres valent en mémoire, sans fsync ni vrai réseau. `handoffs.install_to_first_write_us_log2`
mesure en production le délai entre l'installation et la première écriture
appliquée localement.

## Pistes (statut : proposé)

Voir [chemin-ecriture.md](chemin-ecriture.md#pistes-statut--proposé).
