# Explore en local sur trois nœuds

Un seul lanceur, `scripts/local/explore.sh`, monte Explore avec la scène
Anglet 1 km (3D), la météo AROME et l'immobilier (DVF 2020) répartis sur trois
nœuds Indexus.

## Disposition

```
indexus/
  core/ sdk-js/ dashboard/ experiences/       dépôts de travail (node_modules installés)
  core/.local/unified-experiences/            ancien montage, gardé en sauvegarde
  _run/core/ _run/sdk-js/ _run/dashboard/ _run/experiences/   worktrees lancés
  _run/.data/                                 état du nouveau montage
```

Les worktrees de `_run` réutilisent les `node_modules` des dépôts de travail par
lien relatif (`_run/experiences/node_modules -> ../../experiences/node_modules`),
créé par le lanceur s'il manque.

## Lancer, arrêter

```sh
cd indexus/_run/core
scripts/local/explore.sh        # lance, ou reprend ce qui manque
scripts/local/explore.sh stop   # arrête tout ; les données restent
```

Il faut Go 1.26, Node 22 et curl. Le lanceur est idempotent : relancé, il garde
les services vivants, ne refait ni l'export ni l'import (marqueurs `done`) et
s'arrête au premier problème avec un message (port occupé par un autre
processus, base verrouillée, disque insuffisant…).

Étapes : 1 outils · 2 construction de `node`, `issuer`, `localdata` dans
`_run/.data/bin` · 3 arrêt de l'ancien montage s'il tourne (pids de son
`services.json`) · 4 export, en lecture seule, de ce qu'Explore lit dans
l'ancienne base · 5 traduction des locations natives vers l'alphabet unique,
pendant l'export · 6 issuer et trois nœuds · 7 import à travers le maillage ·
8 gateway et Explore · 9 vérification par le SDK (3D, météo, DVF en IXB2).

## Ce qui tourne où

| Service | Adresse |
| --- | --- |
| Explore, Anglet, météo | http://127.0.0.1:5174/explore.html?scene=anglet |
| … avec l'immobilier sur la météo | http://127.0.0.1:5174/explore.html?scene=anglet&data=both |
| Gateway du dashboard (`/api`) | http://127.0.0.1:3847/api/mesh |
| Nœuds 1, 2, 3 (p2p / monitoring) | 21031-21033 / 19031-19033 |
| Issuer | 22030 |

Réseau `indexus-explore-local`. Le nœud 1 crée le réseau (`init`), les nœuds 2
et 3 le rejoignent par bootstrap. Leurs noms (`_run/.data/names`) sont choisis
d'après l'export par `localdata -names` pour que les cellules XOR se partagent
les données ; l'import écrit à travers le maillage (`localdata -write`), chaque
nœud transmettant l'écriture au détenteur de la zone. Le lanceur affiche la
part de chaque nœud. Le dashboard d'administration (5173) n'est pas lancé ; au
besoin : `cd _run/dashboard && node node_modules/vite/bin/vite.js --host 127.0.0.1 --port 5173`
(il passe par la même gateway).

## Données

L'export garde (`COLLECTIONS`, `CONTENT_PATHS`, `TRANSLATE` en tête du lanceur) :

- `DvFMV2020idx0001` (DVF), traduit vers l'alphabet unique ;
- `AromeWinter00001`, le catalogue météo (clé fixe `A`, non traduite) ;
- les collections de la scène (`Ang…`) ; les feuilles natives `AngVegS…` et
  `AngBldS…` sont traduites, les blocs de contenu gardent leur adresse
  (SHA-256 du chemin) ;
- les blocs de contenu dont le chemin commence par `world/catalogue.json`,
  `world/anglet` ou `data/indexus/arome/`, dans toute collection.

Les autres scènes du catalogue répondent HTTP 422 : Explore les ignore. Le
dessin et Chronicle ne sont pas exportés.

## Journaux et état

`_run/.data/logs/` : `issuer.log`, `node1.log`…`node3.log`, `import.log`,
`gateway.log`, `experiences.log`. `_run/.data/pids/` : un pid par service.
`_run/.data/export/counts.json` : comptes exportés et traduits.
`_run/.data/node1..3/` : configuration et base de chaque nœud.

Repartir de zéro : `explore.sh stop`, supprimer `_run/.data`, relancer. L'ancienne
base n'est jamais modifiée et l'export la relit.

Organisation des points d'entrée et connexion partagée :
[Organisation des expériences](experience-organization.md),
[alignement du SDK](sdk-alignment.md).
