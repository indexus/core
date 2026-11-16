# Contrat exécutable borné de réplication

Ce paquet n'importe que la bibliothèque standard Go. Aucun code de production
n'est modifié ni importé. Il spécifie un groupe de placement et un seul transfert
0 → 3, pas une implémentation de Raft utilisable en production.

## État et transitions

- Trois votants initiaux `{0,1,2}`, puis `{1,2,3}` après promotion de la copie 3,
  initialement non votante. Quatre machines/disques distincts par construction.
- Termes et votes persistés, comparaison `(dernier terme, longueur)` à l'élection,
  journal ordonné, quorum 2/3, engagement d'une entrée du terme courant et de son
  préfixe. `seal` ajoute un no-op du terme courant pour un suffixe hérité.
- Persistance, engagement, application et ACK sont des événements distincts.
  Les commandes sont symboliques et identifiées ; l'application durable dérive
  l'état de contrôle et l'index appliqué du préfixe engagé.
- Handoff : fence et F, transfert vers 3, installation, puis promotion. La fence
  reste fermée jusque-là. La promotion exige le rattrapage complet de 3 et les
  deux majorités `{0,1,2}` et `{1,2,3}`. Elle invalide les anciens certificats ;
  une nouvelle élection de terme supérieur est nécessaire pour servir.
- Crash de processus : volatil (rôle, votes reçus) perdu ; disque, terme, vote,
  journal, index appliqué et contrôle conservés. Redémarrage du même disque.
- Messages de votes et append : queue bornée, livraisons arbitraires, pertes,
  duplications, retards, partitions symétriques et guérison. Un append transporte
  le journal entier ; il abstrait les échanges prevIndex/prevTerm et le rattrapage.
  Un append retardé plus court ne tronque pas un suffixe compatible.

## Abstractions fortes et exclusions

L'engagement est un **certificat frais atomique** : le modèle observe en une
transition les disques et termes d'un quorum joignable dans les deux sens.
Il ne modélise pas les réponses AppendEntries en vol ni la découverte tardive
d'un engagement. Cette règle est plus forte qu'un protocole réseau réel ; elle
ne qualifie donc pas la gestion des réponses périmées d'une bibliothèque Raft.
La configuration engagée et le préfixe engagé sont un état abstrait commun ;
les nœuds appliquent uniquement un préfixe présent localement. Le déploiement
asynchrone de commitIndex, des configurations locales et des certificats n'est
pas vérifié. La promotion est une transition de consensus conjoint atomique,
pas les phases réseau joint/final d'une reconfiguration Raft. Ces raffinements
restent nécessaires avant une bascule automatique réelle.

L'oracle garde séparément les élections, préfixes, ACK et certificats observés.
Il compare le préfixe à chaque élection et engagement, les témoins des ACK et
promotions, l'application et la possibilité de reconstruire le contrôle après
la perte d'un membre. Il n'autorise aucune transition. REP-1/2/3/5/6 sont contrôlés
après **chaque événement**, REP-4 pour l'état symbolique. REP-7 est une hypothèse
structurelle, pas une vérification du placement physique.

Pas de disque malhonnête, effacement, perte corrélée de disques, fsync déchiré,
Byzantin, temps réel, lease, ReadIndex, données/recettes/tombstones encodés,
RequestID ou fenêtre de rétention, snapshot, compactage, capacité, topologie XOR,
plusieurs groupes, plusieurs transferts, hiérarchie parent/enfant ni liveness
sous ordonnancement injuste. Les données symboliques ne prouvent pas la sûreté
des formats de stockage ou de l'application réelle.

## Exploration et reproduction

`TestExplore` parcourt les graines 0 à 3999, 320 événements par graine, soit
1 280 000 événements. Un tiers part de l'état vide ; les autres utilisent une
courte mise en place dont l'ordre des livraisons et la frontière durable du
transfert dépendent de la graine, puis passent à l'ordonnancement adversarial.
Cela exerce réellement les ACK et les phases avancées du handoff plutôt que de
passer presque toute l'exploration sans primaire. Maximum : quatre membres,
64 messages en attente (débordement = perte), 320 propositions/termes au plus,
un changement de configuration et un transfert. Aucun postulat d'équité réseau.
Budget du test : 50 s, avec contrôle entre graines ; pas une preuve exhaustive
ni un arrêt garanti au niveau du processus sur une machine arbitrairement lente.

Depuis la racine du clone :

```sh
export GOCACHE="$HOME/indexus-personal/.cache/go-build"
export GOMODCACHE="$HOME/indexus-personal/.cache/mod"
go vet ./internal/replication/...
go test ./internal/replication/... -count=1 -v
go test -race ./internal/replication/... -count=1
```

Un échec imprime graine et trace rejouable avec `Replay`. `Minimize` retire les
événements jusqu'au point fixe : la trace est **1-minimale** (retirer un seul
événement ne reproduit plus un échec), sans garantie de longueur globalement
minimale. Les index de livraison sont relatifs à la queue au moment du rejeu.

`Fault` est le drapeau injecté à `New`/`Explore` : `NoFault`, `LocalACK`,
`UncheckedElection`, `EarlyPromotion`. `TestFaults` vérifie les trois réfutations,
leur trace 1-minimale et l'absence d'échec du même scénario sans défaut.
Les contre-épreuves sont construites avec le même moteur d'événements ; elles
ne modifient jamais directement les journaux ni l'oracle. Le test de transfert
retire le primaire avant la première commande et après chacun des cinq
engagements, termine avec les survivants puis vérifie un ACK à destination.

## Suite recommandée

Livraison 2 : journal de propositions séparé de l'état visible, puis application
atomique et idempotente des données, tombstones, reçus et index appliqué. Couper
et rouvrir le vrai stockage à chaque frontière, tester retry et bulk, sans
activer l'élection automatique. Choisir ensuite une bibliothèque de consensus
éprouvée et raffiner les certificats atomiques de ce modèle en messages et
configurations locales avant de qualifier la livraison 3.

Pour rejouer une graine seule ou activer un défaut depuis la ligne de commande :

```sh
go test ./internal/replication/model -run '^TestExplore$' -args -model-seed=1
# Échec volontaire REP-1, graine et trace imprimées :
go test ./internal/replication/model -run '^TestExplore$' -args -model-seed=1 -model-fault=local-ack
```

## Validation du 16 novembre 2026

Go 1.26.0, darwin/arm64, caches placés dans `~/indexus-personal/.cache/`.
La toolchain déjà présente sous
`~/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.26.0.darwin-arm64/bin/` a été
invoquée directement avec `GOTOOLCHAIN=local`, sans téléchargement.

- `go vet ./internal/replication/...` : succès.
- `go test ./internal/replication/... -count=1 -v` : succès ; exploration
  4 000 × 320 en 0,424 s, paquet en 0,871 s.
- `go test -race ./internal/replication/... -count=1 -v` : succès ; exploration
  en 5,456 s, paquet en 6,852 s.
- Les trois défauts sont détectés (REP-1, REP-2, REP-5), avec traces 1-minimales
  de 5, 16 et 30 événements ; les scénarios témoins sans défaut passent.
- Les six frontières de perte du primaire passent, ainsi que le primaire isolé
  proposant un suffixe conflictuel puis redémarrant, et la reprise d'une fence
  héritée non engagée via un no-op du nouveau terme.

La note `docs/design/replication.md`, non suivie dans le dépôt source au moment
du clone, est copiée sans modification pour rendre le contrat et ses liens
consultables dans cette branche. Le dépôt source reste inchangé.
