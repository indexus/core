# Production AWS — 7 novembre 2026

Le cœur Go nettoyé, le SDK partagé, les backends de configuration et les quatre
apps ont été déployés sur le serveur AWS existant, en `eu-west-3`.

## Données actives

| Collection | Records |
| --- | ---: |
| `DvFMV2020idx0001` | 546 278 |
| `DrawAdaptive0001` | 69 |
| `AromeWinter00001` | 1 |
| `LocalAssetData01` | 18 489 |
| Total | 564 837 |

Une copie cohérente du fichier local a été prise après arrêt bref du seul nœud
local, puis celui-ci a été relancé. Les records ont été exportés via Go et
réimportés dans une base neuve portant l'identité du nœud AWS. Les clés et le
réseau de production sont conservés ; l'identité physique du disque local, les
reçus de replay et les preuves d'autorité ne sont pas transplantés.

La réexportation de la base AWS préparée a exactement la même empreinte que
l'export local canonique :

`d268da25b44d905e733b90eef3ed726d744bfe8c7025941153707629ff4ba458`

## Version initiale

- Binaire `Indexus production-20261107`, Go 1.26.0, Linux amd64.
- Runtime : `/opt/indexus-dvf/releases/20261107`.
- Données : `/var/lib/indexus-dvf/releases/20261107/backup.causal.db`.
- Apps : `/srv/indexus-experiences/releases/20261107-unified-sdk`.
- Go soft memory limit : `1536MiB`.
- La configuration publique SDK passe maintenant par les endpoints de lecture
  `/api/health` et `/api/mesh`. Les autres opérations administratives restent
  hors du site public ; les tokens publics restent limités à la lecture.
- Le dessin public charge `DrawAdaptive0001`, comme le local. Son ancien choix
  par défaut `DrawNetworkDemo2`, absent de ce jeu de données, a été retiré.
  Les modifications dans l'atelier public restent limitées à la session.

## Vérification

Les cinq services systemd (nœud, issuer, API, admin et Caddy) sont actifs.
Les quatre pages renvoient HTTP 200. Les lectures via le SDK ont vérifié les
manifestes météo et des cinq scènes 3D, les 69 records de dessin et les 546 278
ventes. Le navigateur affiche la météo, la scène Lyon prête, la carte DVF et
le dessin synchronisé. Une lecture P2P sans token renvoie 401 ; une route
publique destructive reste inaccessible (404).

Les builds SDK, météo, 3D, dessin/immobilier et admin passent. Les 66 tests du
dashboard et le test d'export des payloads/tombstones passent, ainsi que vet
sur l'outil de transfert. Les preuves brutes et la capture sont conservées
sous `.local/production-20261107`.

## Retour arrière

L'ancienne base, ses unités systemd, la configuration Caddy et les exécutables
sont conservés dans `/var/lib/indexus-dvf/rollback-20261107`. La bascule disposait
d'un retour automatique sur erreur, qui n'a pas été déclenché.

Sur le serveur, le retour manuel est :

```sh
sudo bash /opt/indexus-dvf/releases/20261107/rollback.sh
```

Le script arrête les services, remet l'ancien répertoire de données et les
unités/configuration, restaure le lien de release statique, puis relance les
services. Les données de la nouvelle version restent conservées séparément.

## Redimensionnement AWS — 7 novembre 2026

L'instance existante a été arrêtée proprement, redimensionnée puis redémarrée :

| Paramètre | Avant | Après |
| --- | --- | --- |
| Type | m6i.4xlarge | m6i.large |
| vCPU | 16 | 2 |
| RAM nominale | 64 Gio | 8 Gio |
| Tarif Linux On-Demand Paris, 730 h estimées | 654,08 $/mois | 81,76 $/mois |

Le même volume `vol-089972711ff3a3f06` et la même IP fixe sont conservés.
Aucune base ni clé n'a été remplacée. Les cinq services démarrent automatiquement.
AWS indique `SystemStatus=ok` et `InstanceStatus=ok`.

Le démarrage sur l'hôte froid a nécessité plusieurs minutes de réchauffement :
les premiers contrôles DVF ont dépassé leur délai pendant cette phase. Une fois
le cache prêt, la lecture HTTP de l'agrégat racine DVF a pris environ 70 ms.
La vérification SDK complète a ensuite réussi : quatre pages HTTP 200,
manifestes météo/3D lisibles, 69 records de dessin et 546 278 ventes DVF.
Le compteur global reste de 564 837 records.

Le choix `m6i.large` est également enregistré dans le module Terraform du dépôt
`dashboard` (variable par défaut et tfvars locaux). Aucun apply global Terraform
n'a été lancé : le changement a concerné uniquement le type de l'instance existante.
L'économie estimée sur le calcul est de 87,5 %, hors disque, trafic et taxes.

## Simplification déployée — 7 novembre 2026

Version active : `production-20261107-simplified`, Go 1.26.0 Linux amd64.
Runtime : `/opt/indexus-dvf/releases/20261107-simplified`.
Le nœud démarre par `node serve -config .../node.json` ; les anciennes options
ne sont plus interprétées. La base et les clés restent à leurs chemins précédents,
avec les mêmes identités `indexus-dvf` / `indexus` et les 564 837 records.
Le budget Go reste `1536MiB`, la capacité de données 32 Gio et la protection mémoire 70 %.

Le nœud ne lie plus QUIC ni le serveur de profilage. HTTP/3 reste fourni par
Caddy. L'issuer ne fournit plus les opérations de provisionnement : celles-ci
appartiennent à `cmd/provisioner`, compilé mais non activé sur cette production.
Le dashboard utilise la release courante avec le SDK partagé et le panneau de
configuration réduit. La release statique IGN du site public est conservée.

Une première bascule a déclenché le retour arrière automatique : le dossier SDK
cible d'un lien symbolique du dashboard manquait dans l'assemblage. Après ajout
de cette dépendance, les imports et un démarrage du dashboard sur un port de
contrôle ont été vérifiés avant une seconde bascule réussie.

Validation : 907 tests/sous-tests Go réussis, 9 ignorés, `go vet`, tests avec
`-race` sur le runtime et les adaptateurs modifiés, 66 tests dashboard, builds
et validation Terraform. Relecture SDK de la racine DVF (546 278), du dessin
(69), du catalogue météo (1) et des cinq manifestes 3D. Les lectures sans token
renvoient 401 ; la route publique d'écriture reste inaccessible (404).
Les cinq services sont actifs et les pages publiques répondent 200.

Retour arrière de cette bascule, sans remplacement de données :

```sh
sudo /opt/indexus-dvf/releases/20261107-simplified/rollback.sh
```

Le local utilise également le nouveau nœud et le nouvel issuer, avec la même
base `.local/unified-experiences/backup.causal.db`. Les quatre expériences
sont servies sur les ports 5173 et 5174.

## Mise à jour du 8 novembre — flux de contenu et Explore

Nœud actif : `/opt/indexus-dvf/releases/20261108-content-stream-r2/bin/node`,
version `production-20261108-content-stream`. SHA-256 :
`3d8cdca235cdd668b311979c283a1d541f518ed59d457cf65d047b1ce0eaf1d1`.
La base, l'identité, l'issuer et la limite Go de 1536 Mio restent ceux de la
release précédente. Un override systemd change uniquement l'exécutable.

`/content` projette les enregistrements Indexus en flux binaire authentifié ;
Caddy autorise cette route GET sur les chemins P2P existants. Le gzip stocké
est transmis sans recompression ; le mode identity a été vérifié publiquement
sans Content-Encoding ajouté par le proxy. Les autres méthodes et applications
conservent leurs règles d'accès.

La première tentative a rétabli l'ancienne version automatiquement : le test
`/ping` utilisait un appel sans jeton. La reprise a employé un contrôle authentifié.
Le nœud, issuer, dashboard, administration et Caddy sont actifs après bascule.
Suite Go complète, race et vet sur l'adaptateur HTTP réussis.

Explore actif : `/srv/indexus-experiences/releases/20261108-content-clean`.
Le nettoyage final retire le paramètre URL de compression du viewer ; le SDK
garde ce contrôle pour les benchmarks. Le nœud et les données sont inchangés.
Ses 1 101 projections binaires Anglet et leur manifeste ont été publiés avec
le SDK et relus ; données sources et agrégats canoniques conservés. Le catalogue
et les autres entrées statiques ne sont pas remplacés. Relectures publiques :
DVF 546 278, dessin 69, catalogue météo 1, cinq scènes LiDAR.

Retour complet (manifeste de rendu, nœud et frontend) :
`sudo /opt/indexus-dvf/releases/20261108-content-stream-r2/rollback.sh`.
Le manifeste est protégé contre l'écrasement d'une modification postérieure.
Les nouveaux blobs restent conservés. Retour du seul dernier frontend :
`sudo /srv/indexus-experiences/releases/20261108-spatial-priority/rollback-spatial.sh`.
