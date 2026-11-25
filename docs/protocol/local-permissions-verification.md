# Qualification des permissions locales

**Statut : noyaux et scénarios réseau ciblés testés ; qualification complète en cours.** Cette page
n'attribue pas aux nouvelles permissions les résultats d'un ancien binaire.
Une ligne de test pur ou de TLC n'est pas une preuve du chemin HTTP et du disque.

## Ce qui a été exécuté

| Sujet | Preuve présente | Portée et limite |
| --- | --- | --- |
| Ticket, confirmation, clôture et rejeu | `TestLocalPermissionsTicketLifecycle`, `TestLocalPermissionsTentativeCancelAndValidation` | Transitions pures ; pas un fsync ni une transaction de stockage |
| Retour de région et vieux install | `TestLocalPermissionsReturnAndCompactedReplay` | Permissions locales et anciens paquets ; le montage des octets doit avoir ses propres tests |
| Consommer les deux frères ; compteur épuisé | `TestLocalPermissionsCoalesceAndOverflow` | Noyau pur ; l'exclusion d'un parent épinglé reste à vérifier dans l'orchestrateur |
| Membership indépendante de l'autorité | `TestMembershipConvergesWithoutHandoffHistory`, `TestMembershipRejectsConflictsAtomically` | Annonces honnêtes compatibles ; pas de convergence universelle en présence de forks |
| Destinations futures et retour physique | `TestMembershipFutureEndpointAndPhysicalReturn` | Résolution des routes, sans acquisition de droit |
| Publication concurrente | `TestMembershipConcurrentPublication` sous `-race` | Concurrence exercée, pas preuve de tous les ordonnancements |
| 64 caches, partitions et oubli des déplacements | `TestMembership64PeersRepartitionAndDrain` sous `-race` | 768 déplacements, 32 768 messages, 64 records/copie, JSON final 9 348 octets ; aucun disque réel ni SLA |
| Transport membership | `TestMembershipWireConvergesAndUsesOneReceiptPerPeer`, `TestMembershipWireLostReplyAndReceiverRestart` | Contrôle seul, callbacks de test ; pas encore le chemin complet d'écriture |
| Couverture et renvois après sérialisation JSON | `TestQueryCoverageFailedHintCannotSatisfyMandatoryReferral`, `TestQueryCoverageJSONDistinguishesKnownEmptyFromUnknown`, `TestQueryCoverageIgnoresOutOfScopeJSONReferral`, `TestQueryCoverageJSONFollowsMandatoryLatestACK` | Quatre tests contre DTO JSON, dont échec initial/découverte devenu obligatoire ; pas un serveur HTTP réel |
| Saturation du transport asynchrone | `TestMembershipWireScheduleNeverWaitsAndClosesFlights`, `TestMembershipWireBoundsPeerReceiptsAndRetries` | Soumission bornée et non bloquante dans les scénarios exercés |

Les tests sont dans `internal/causal/*_test.go` et
`internal/mesh/membership_wire_test.go`. Leurs noms n'impliquent aucune preuve
mathématique générale.

## Premier pont vers les vraies méthodes du protocole

Les **12 scénarios de `internal/mesh/service_test.go`** ont passé sous `-race`
contre les fichiers de production, dans une compilation ciblée pendant le portage
des autres tests (commit de tests `176ad61`). Il ne s'agit pas encore du résultat
`go test -race ./...` du remplacement entier. Le transport est en mémoire et les
stores de cette fixture ont `NoSync: true` : ces résultats vérifient le parcours
et les assertions, pas une durée réseau réelle ou la durabilité sur panne électrique.

Les assertions conservées couvrent notamment :

- `TestConcurrentJoinsStaleRoutingAndPartitionHeal` : conservation des lignes,
  convergence après partition et un écrivain parmi chaque sonde ;
- `TestMoveHostKeepsXORAndFencesOldDisk` : A→B→A sur les disques d'origine,
  refus de l'ancien disque, ACK et données conservés, endpoint 1 puis 2 ;
- `TestMirrorConcurrentWritesAndLostInstallACK` : mutation pendant copie,
  réponse d'installation perdue et rejeu sans résurrection ;
- `TestCompetingJoinFinishesPersistedTokenReservation` : une réservation
  abandonnée ne bloque pas un autre join sans worker de reprise séparé ;
- `TestJoinActivatesOnFirstInstallAndForwardsTheRest` : R sert sa première région
  et relaie vers S la région non installée avant la fin du join ;
- `TestZONE1_WriteAckedByOneSideDuringMigration` : lots forcés à un point,
  premier point écrivain sur R, deuxième encore sur S, exactement un ACK direct.

Cette passe a exposé de vrais défauts du remplacement : publication d'activation
sur une migration physique, attribution de numéro d'endpoint, résolution des
sources entrantes et reprise d'une réservation épinglée. Les corrections sont
dans les chemins de production ; les assertions n'ont pas été remplacées par
de simples tests de compilation.

Les tests de couverture JSON ont également passé sous `-race`. Un contrôle
négatif par overlay externe retire la vérification d'échec d'un pair devenu
obligatoire : les deux sous-cas (candidat initial et découverte ultérieure)
renvoient alors un succès partiel, détecté par le test. Aucun fichier de production
partagé n'est muté pour cette expérience. Le test positif avec données plus récentes
vérifie séparément que les renvois survivent à la sérialisation JSON.

## Modèles TLA+ et contre-exemples obligatoires

| Modèle positif | Graphe exploré | Propriété et contrôle négatif |
| --- | ---: | --- |
| `ReceiverTickets` | 501 888 états distincts | Écrivain unique, ACK de fermeture justifié, slot confirmé conservé ; trois mutations réinstallent un ticket clos, oublient un slot ou omettent la fence |
| `TicketData` | 1 472 états distincts | Conservation des ACK et dernière révision au détenteur ; mutations : pas de copie, collecte précoce, ancien collecteur effaçant le retour |
| `FirstFenceCancellation` | 20 états distincts | Annulation seulement avant la première fence, slot conservé ; `CancelAfterPointFence` produit deux écrivains dans 20 états visités |

`ReceiverTickets` est limité à deux disques, deux cellules, trois allocations par
disque et deux offres. Sa vérification temporelle concerne ce graphe contraint ;
elle n'est pas une preuve non bornée de vivacité. `TicketData` traite une région,
une révision et A→B→A. Le petit modèle d'annulation isole un point dans une région :
un point est déjà émis/installable avant la clôture régionale. Il vérifie la sûreté,
**sans propriété temporelle ni mesure de durée**.

Ces modèles ne sont pas une composition formelle entre eux et ne raffinent pas
les transactions Go. Les contrôles négatifs doivent échouer avec l'invariant
attendu ; un timeout, une erreur de syntaxe ou un autre invariant ne compte pas.
Le [runner](../../spec/handoff/check.py) vérifie le code de retour et le message
TLC. Ses résultats positifs signifient seulement que les vérifications configurées
ont passé ; certains anciens modèles n'ont aucune propriété temporelle.

## Obligations de l'intégration avant livraison

| Garantie à garder | Vérification d'intégration exigée |
| --- | --- |
| Écrivain unique | Sur les vrais prédicats de commit, source interdite après fence ; cible interdite avant installation atomique |
| ACK durable | Coupures aux frontières de commit, réouverture, dernier delta et reçus conservés |
| Annulation sûre | Rejet après **première fence**, même avant émission régionale ; reprise persistée de la même opération |
| Rejeu sans effet | Après collecte et retour A→B→A, ancien point/région ACK sans montage d'octets anciens |
| Admission sans attente globale | Builder/diffusion de membership indisponibles pendant le lot ; écritures installées et reprise restent possibles |
| Lecture fraîche exacte | Pages MVCC + couverture de l'espace vide + sources/successeurs obligatoires ; trou ou pair indisponible refuse le succès partiel |
| Totaux exacts pendant join | Pas de double contribution ni perte d'ACK après transfert, partition et déplacement physique |
| Décharge immédiate | Distinguer première installation, premier ACK cible par relais, apprentissage de route directe et clôture entière |
| État borné par le présent | Après de vrais cycles disque, aucun graphe de certificats/anciens endpoints ; restent fragmentation actuelle, slots réels et tombstones |

Les noms des nouveaux tests de panne disque/HTTP seront ajoutés quand leurs chemins
seront effectivement branchés et exécutés. Cette liste n'est pas une déclaration
de réussite. Une simulation de caches ne remplace pas ces tests.

## Mesurer le gel sans confondre les horloges

Il faut enregistrer, par lot et opération : admission confirmée, début de fence,
fin de montage durable, premier ACK utilisateur chez la cible, premier accès
direct, clôture et collecte. Le gel du lot n'est ni la durée du join ni le délai
d'apprentissage du routage. Un dispositif en mémoire ou une horloge simulée ne
prédit pas le fsync, le réseau ou la saturation sur AWS. Aucun nouveau budget AWS
n'est engagé par cette qualification locale.
