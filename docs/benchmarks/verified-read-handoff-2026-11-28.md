# Lecture vérifiée pendant un transfert — 28 novembre 2026

[REM-157](https://linear.app/remi-henriot/issue/REM-157) suit le délai de
visibilité après l’ACK et les reprises pendant le chargement client.

## Rejeu apparié du correctif

Avec le SDK `e672fb3`, un banc HTTP de deux pairs sur le même poste a alterné
trois passages par version Core. Une écriture est programmée toutes les 40 ms
sur une zone de profondeur maximale. Un join débute après 800 ms sur une zone
chargée pendant que les écritures continuent. Le client interroge le détenteur,
lit les enregistrements directs et vérifie l’empreinte et la garde qui encadrent
la lecture. Il compare les identifiants, les révisions et les 128 coordonnées.

| Mesure | Core 8a6f6e56 | Core 386ccc0a |
| --- | ---: | ---: |
| Écritures acquittées et vérifiées | 480/480 | 480/480 |
| Vérifiées chez le receveur avant la fin du join | 84 | 88 |
| Reprises pour empreinte inconnue avant lecture | 31 | 1 |
| Reprises pour changement de garde | 27 | 22 |
| ACK → lecture vérifiée p50 / p95 / p99 (ms) | 7,83 / 18,89 / 65,61 | 7,64 / 14,40 / 25,13 |

Le [correctif](https://github.com/indexus/core/commit/386ccc0a) autorise
l’empreinte de la zone maximale dès que son droit local est installé, avec
contrôle de la garde. Une empreinte portant sur un préfixe plus court couvre
aussi ses descendants et reste soumise aux vérifications de cette portée.

## Rejeu des révisions intégrées

Core `b297dd43`, SDK `43980e5`, trois joins, 160 écritures programmées
par passage et 160 vecteurs f32 synthétiques de dimension 128, graine 157.
Les **480 écritures** sont acquittées et vérifiées, dont **64** chez le
receveur avant la clôture du join. Trois reprises relèvent d’une empreinte
inconnue et 64 d’un changement de garde. Le délai ACK → lecture vérifiée
est de **9,76 / 24,08 / 42,22 ms** au p50/p95/p99. Le p99 du retard
d’envoi est de 1,06 ms.

Ce dernier passage vérifie les révisions intégrées. Le corpus et
l’ordonnancement diffèrent du rejeu apparié. Le chronomètre inclut la
cadence de sondage, le réseau local et les reprises.

## ACK → résultat IVF sur un préfixe court

Un second banc utilise les mêmes révisions intégrées et trois joins
locaux. Il remplace successivement un vecteur sur `zz0`, recharge une
coupe gardée de neuf documents et construit un petit IVF à deux centres.
Chaque auto-requête doit retrouver la version attendue à distance nulle.
Le corpus contient des vecteurs f32 synthétiques de dimension 128.

| Mesure | Toutes les versions | Transfert actif aux deux bornes |
| --- | ---: | ---: |
| Versions vérifiées | 466 | 362 |
| Reprises de lecture | 329 | 131 |
| ACK → lecture vérifiée p50 / p95 / p99 (ms) | 2,36 / 7,17 / 384,06 | 2,37 / 6,41 / 67,70 |
| ACK → résultat IVF p50 / p95 / p99 (ms) | 2,42 / 7,23 / 384,14 | 2,43 / 6,48 / 67,78 |

Aucune reprise d’écriture. Sur les 329 reprises de lecture, 323 suivent une
empreinte inconnue avant chargement, quatre un HTTP 409 et deux un changement
d’empreinte. L’écart entre le p99 de lecture vérifiée et celui du résultat
IVF est faible dans ce banc à neuf documents. La prochaine optimisation
de REM-157 consiste à mesurer l’intérêt d’une preuve réservée aux
enregistrements directs du préfixe, avec un contrat et une clé de cache
propres, tout en conservant la garde pendant le rechargement.
