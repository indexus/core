# Recherche filtrée, sessions et mises à jour — 28 novembre 2026

Ce bilan reprend les mesures de REM-152 et REM-158. Chaque ligne indique le
point de départ du chronomètre. Les expériences utilisent SIFT à 128 dimensions,
un top 10 et, sauf indication contraire, un filtre fixe qui sélectionne une
ligne sur seize. L’oracle calcule les voisins exacts de la sélection.

## Requêtes sur un index déjà construit

| Corpus | Méthode | Rappel@10 SDK / Faiss | p50 / p95 / p99 SDK (ms) | p50 / p95 / p99 Faiss (ms) |
| ---: | --- | --- | --- | --- |
| 100k | Scan exact | 100 % / 100 % | 3,642 / 4,582 / 6,393 | 0,073 / 0,095 / 0,177 |
| 100k | IVF, 16 cellules sur 64 | 98,91 % / 98,91 % | 1,339 / 2,000 / 2,889 | 0,030 / 0,049 / 0,130 |
| 1M | Scan exact | 100 % / 100 % | 49,376 / 60,319 / 92,367 | 0,679 / 0,827 / 0,894 |
| 1M | IVF, 16 cellules sur 64 | 99,53 % / 99,53 % | 17,342 / 21,770 / 26,084 | 0,236 / 0,335 / 0,365 |

SDK `eba991b`, Faiss CPU 1.16.0 à un thread, sur le même poste. Chaque
moteur reçoit les mêmes 64 requêtes. Le temps inclut la matérialisation
usuelle de ses résultats. À 1M, Faiss est environ 73 fois plus rapide au
p50 sur la sélection IVF de 62 500 vecteurs. Avec 64 mesures, le p99
correspond au maximum observé.

## Sessions avec récupération distante des données

Turbopuffer en AWS Irlande, trois séries des mêmes 64 requêtes. Le deuxième
passage chaud sur 1M atteint 99,06 % de rappel, avec 43,3 ms au p50 et
46,1 ms au p95 côté client. La série entière prend 2,81 s. Le même passage
sur 100k atteint 99,22 % de rappel et 44,3 ms au p50.

Un essai distinct récupère 62 500 vecteurs déjà filtrés dans leur propre
namespace. Il lit 63 pages et 44,5 Mo de réponses en 3,96 s. Le premier
cycle avec acquisition, construction IVF et 64 recherches SDK prend
environ 5,55 s à 99,53 % de rappel. Une série suivante sur cet index déjà
construit prend environ 0,85 s. L’export concurrent du corpus complet de
1M a été interrompu pendant le nettoyage. Le coût d’acquisition de cette
sélection via les pages DPIP reste à mesurer.

Les 10 millions de documents testés dans la même campagne concernent le
comptage filtré sur des attributs booléens. Les 144 comptages distants aux
trois tailles concordent avec l’oracle. Le plafond mesuré pour la recherche
vectorielle dans cette campagne est de 1M.

## Ajouts IVF avec centroïdes fixes

SDK `e672fb3` sur une sélection initiale de 62 500 vecteurs. Trois
répétitions de huit lots de 64 ajouts uniques sur une cellule ciblée.
La médiane par lot passe de 1 056,646 ms en reconstruction à 1,062 ms en
ajout aux listes. Les 3 072 classements ordonnés concordent et les 1 536
auto-requêtes retrouvent l’identifiant ajouté à distance nulle. Rappel
final de 99,69 %. Les centroïdes restent fixes pendant l’essai.

La prochaine mesure de REM-152 est une session adaptative à partir de
pages DPIP acquises sur le réseau, avec changement de filtre et comparaison
à budget de rappel commun. Pour REM-158, la qualification doit encore
couvrir une dérive longue, le coût de changement de centroïdes et les
rafales sous lectures. [Plan de campagne](search-campaign.md) ·
[Pilote SDK versionné](sift-session-1m-20261128.json)
