# Droits locaux, tickets et membership

**Statut : architecture cible en cours d'intégration, 25 novembre 2026.**
Les noyaux purs et le transport de contrôle ont leurs tests. Ce document n'annonce
pas encore que tout le stockage et le protocole réseau utilisent ce contrat.
La [matrice de qualification](local-permissions-verification.md) distingue les
preuves déjà obtenues des chemins restant à brancher. Aucun résultat AWS ancien
ne qualifie cette nouvelle architecture.

## Trois questions différentes

Prenons une zone Q qui passe de S à R.

| Question | Réponse conservée | Effet |
| --- | --- | --- |
| Où essayer d'envoyer la requête ? | Membership XOR, adresse actuelle, indice d'un ACK récent | Choisit une destination ; peut être en retard |
| Qui peut acquitter une écriture ? | Droit installé sur le disque et absence de fence sortante | Autorise le commit local |
| Quels octets sont réellement présents ? | Données installées, progression du transfert et reçus durables | Empêche un droit sans données et une lecture vide par erreur |

Une adresse joignable n'est pas un droit d'écrire. Un message de membership ne
monte aucune donnée et ne crée aucun droit. Inversement, R ne doit pas attendre
la diffusion de son adresse à tout le réseau pour servir une zone déjà installée.

## Ce qui reste sur un disque

Un droit natif est un triplet `(identifiant opaque, région, propriétaire durable)`.
Le propriétaire lie le vnode à son incarnation de stockage ; changer d'adresse
réseau ne change pas les octets déjà installés. Les droits installés d'un disque
ont des régions disjointes, y compris les adresses où aucune ligne n'existe encore.

Le disque conserve :

- ses droits natifs actuels ;
- un compteur durable monotone ;
- ses transferts encore ouverts ou à collecter, avec leurs points installés ;
- ses renvois de lecture actuels ;
- une membership compacte pour trouver les pairs.

Il ne conserve pas une chaîne de chaque ancien détenteur. Le compteur sert à
nommer les nouvelles opérations source, les admissions du receveur et les
coalescences locales. Il n'est ni une horloge murale, ni un vote, ni une époque
globale du cluster.

Une cession décrit un seul morceau : identité du cluster, opération source unique,
droit parent, contacts source et cible, région cédée, ticket, barrière et digest des
données. La source calcule son complément localement. Le message n'énumère pas
l'histoire ni toutes les sous-régions du réseau.

## Le ticket règle le problème du vieux message

R alloue d'abord un ticket **tentatif**, contenant seulement l'en-tête. La première
copie à chaud confirme ce ticket dans la même transaction que ses premiers octets.
Une copie vide est valide : l'autorité sur l'espace vide doit aussi être transférable.
S persiste la confirmation avant de commencer le moindre gel.

```mermaid
sequenceDiagram
  participant S as S : source
  participant R as R : receveur
  S->>S: réserver opération unique ; rester écrivain
  S->>R: demander admission du morceau
  R->>R: ticket tentatif durable
  R-->>S: ticket
  S->>R: première copie à chaud + ticket
  R->>R: confirmer ticket et octets atomiquement
  R-->>S: confirmation durable
  S->>S: persister confirmation
  loop petits lots, descendants avant parent
    S->>R: copie à chaud et rattrapage
    S->>S: fence durable du lot
    S->>R: dernier delta, sceau et autorisation du lot
    R->>R: installer octets et droit du lot atomiquement
    R-->>S: ACK durable ; R peut déjà écrire ce lot
  end
  S->>S: clôture régionale ; consommer le parent
  S->>R: cession régionale du même morceau et ticket
  R->>R: installer droit natif, conserver les ACK des points déjà installés
  R-->>S: ACK ; collecte source ensuite
```

Un ticket confirmé ne disparaît pas simplement parce qu'un délai est écoulé.
Après la première fence, on reprend la même opération ; on ne rouvre pas S sur
un timeout. Avant cette première fence, S peut annuler durablement, puis demander
à R de fermer son admission. Ce seuil est plus tôt que l'émission régionale :
un point peut déjà appartenir à R alors que le certificat final n'existe pas encore.

## Rejeu et oubli sans registre historique

Après installation, le slot du ticket peut être supprimé. Le compteur durable,
lui, reste. Un ancien paquet dont le ticket a déjà été alloué, sans slot exact
encore ouvert, reçoit un ACK de fermeture **sans remonter aucun octet ni droit**.
Cet ACK est sûr parce qu'une cession valablement émise avait nécessairement son
slot confirmé, conservé jusqu'à installation. Une annulation autorisée précède
la première fence et ne peut produire cette cession.

Un vieux message d'admission sans ticket peut créer un nouveau slot tentatif.
Il ne réactive rien : les anciens paquets gardent leur ancien numéro, et S ne
rebranche jamais une opération déjà émise sur un nouveau ticket. Les slots
seulement tentatifs peuvent être abandonnés sous pression ou au redémarrage.
Le budget d'admission limite cette pression ; les slots confirmés doivent être
repris jusqu'à résolution.

Les points d'un lot portent le même ticket et l'identifiant stable du futur droit
natif, plus la clé canonique complète de zone. La consolidation régionale ne
recopie pas par-dessus les écritures déjà acquittées sur ces points. Un point
provisoire ne sert pas de parent à une nouvelle sous-délégation avant sa
consolidation native.

Quand deux droits natifs sont des frères exacts et appartiennent au même disque,
ce disque peut les consommer tous les deux pour créer leur parent sous un nouvel
identifiant. Cette coalescence n'exige ni accord réseau ni historique conservé.
Un droit épinglé par un transfert ne peut pas être coalescé à son insu.

## Membership compacte, convergence et destinations futures

La membership conserve un record par identité : descripteur vnode immuable,
endpoint courant à numéro croissant et éventuel retrait irréversible avec renvoi.
Le numéro d'endpoint est local au vnode. Un numéro plus récent remplace l'ancien ;
deux endpoints différents au même numéro retenu sont contradictoires.

Les annonces honnêtes compatibles convergent malgré ordre inversé et duplicatas.
Ce n'est pas une résolution universelle de forks : les anciens numéros oubliés
ne peuvent plus être audités, et des retraits cycliques contradictoires sont
refusés. Le producteur ferme son admission et transfère ses droits et renvois
avant d'annoncer sa retraite. Les noms et IDs retirés ne sont pas réutilisés.

Lors d'un déplacement physique A→B→A, R peut servir un morceau avant la publication
de la nouvelle adresse du vnode entier. Ses ACK portent l'endpoint futur attendu.
Tant que la membership connaît un numéro inférieur, l'entrée conserve cet indice
direct ; elle ne le renvoie pas vers le B encore publié. Après rattrapage, la
membership résout normalement les anciens contacts. Aucune de ces décisions
ne modifie les droits sur disque.

Le test déterministe à 64 caches applique 768 mouvements et 32 768 livraisons,
puis retrouve exactement 64 records par cache ; le delta JSON mesure 9 348 octets
dans cette configuration. Ce chiffre décrit ces noms et adresses de test, sans
borne générale de taille ni prédiction réseau. Les identités retirées, les vrais
fragments et les opérations non résolues restent des coûts explicites.

## Lectures : une région inconnue n'est pas une région vide

Une lecture fraîche demande la couverture réellement disponible. Chaque page
rapporte, dans le même snapshot MVCC que les lignes, ses régions installées
**y compris vides**, ses sources encore nécessaires et ses successeurs.

L'entrée commence par les destinations suggérées par XOR, suit les renvois
obligatoires et découvre d'autres pairs si une partie de la région reste inconnue.
Elle réussit seulement après couverture complète et résolution des renvois requis.
Un pair indisponible ou une lacune de couverture donne une attente ou une erreur,
jamais un total partiel présenté comme exact. Les révisions des lignes et les
contrôles de changement de snapshot préservent les écritures acquittées avant
le début de la lecture. La fraîcheur des résumés dérivés est une question séparée.

Les renvois portent les exceptions actuelles, dont les délégations d'espace vide.
Ils migrent avec la responsabilité lors d'un déplacement ; ils ne dépendent pas
de la rétention des anciens reçus de transfert.

## Ce que signifie « gel minimal »

Le gel commence à la fence durable d'un lot et finit quand R peut écrire ce lot.
Le rattrapage chaud, l'admission et la confirmation du ticket précèdent ce seuil.
Les faits à valider après la fence sont locaux au morceau et aux participants ;
aucune validation globale, diffusion de membership ou reconstruction d'ancêtres
ne doit se trouver sur ce chemin.

Cela supprime une dépendance algorithmique ; cela ne promet pas zéro milliseconde.
Réseau, fsync, taille du dernier delta, ordonnanceur et saturation de R restent
réels. Si R tombe après la décision irréversible, préserver l'écrivain unique
peut prolonger l'indisponibilité jusqu'à sa reprise. Il n'existe pas de timeout
sûr qui rende automatiquement S écrivain à nouveau.

## Confiance et reprise

Le modèle couvre des pairs honnêtes, les duplicatas, les messages anciens, les
partitions temporaires et la reprise après crash d'un disque durable. R fait
confiance à la cession du propriétaire local ; il ne revalide plus une descendance
complète jusqu'à la genèse. C'est un changement explicite de garantie par rapport
au protocole historique, pas une compression cryptographique de la même preuve.
Les digests lient les données ; ils ne sont pas des signatures ou un quorum byzantin.

Le compteur, les droits, les fences et les slots confirmés survivent ensemble au
crash. Restaurer un ancien backup sous la même identité peut réutiliser un ticket
ou réouvrir un droit cédé : il faut une nouvelle incarnation et réacquérir les
droits. La perte définitive de l'unique disque détenteur n'est pas réparée par gossip.

Voir la [qualification](local-permissions-verification.md),
le [modèle de panne](failure-model.md), les [modèles bornés](../../spec/handoff/README.md)
et l'[étape historique de checkpoints](authority-frontier.md).
