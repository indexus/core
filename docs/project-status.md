# Indexus — état des stories au 28 novembre 2026

Le projet [Indexus — scale et produit](https://linear.app/remi-henriot/project/indexus-scale-et-produit-aa79afe5d01d) contient 56 stories dans Linear. Sur ce périmètre, 31 sont terminées, 7 en cours, 6 en backlog, 8 annulées et 4 marquées comme doublons. Le projet lui-même est encore marqué Backlog. Les stories techniques REM-152, REM-157 et REM-158 sont également en cours, hors de ce projet.

## Livré et mesuré

| Sujet | État et preuves |
| --- | --- |
| Autorité et handoff | Les droits locaux, bascules par lots, reprises et tests sous pannes sont documentés dans [permissions locales](protocol/local-permissions.md), [transfert de zone](architecture/transfert-de-zone.md) et [matrice des pannes](architecture/pannes.md). Linear marque REM-88, REM-92 et REM-139 comme terminées. |
| Routage direct et stockage | REM-84 et REM-86 sont terminées. Core lit maintenant un document chez son détenteur sur un instantané MVCC. Un test suspend la lecture et valide une écriture concurrente à la même adresse. Le SDK mémorise les détenteurs et descend avec des résumés locaux en mode direct. [Lecture locale](protocol/read-modes.md) · [Core b297dd43](https://github.com/indexus/core/commit/b297dd43) · [SDK 43980e5](https://github.com/indexus/sdk/commit/43980e5) |
| Élasticité avec des lectures en parallèle | Le banc EBS a tenu 8 000 écritures/s et environ 500 lectures/s pendant 45 s. P99 client de 16,384 ms en écriture et 8,192 ms en lecture. Le réseau est passé de 4 à 10 machines, avec 102 vnodes observés au plus. Zéro transfert ouvert à la fin, 116 ms sans écrivain au maximum journalisé, audit réussi sur 512 clés échantillonnées et les totaux de 257 collections. Le dashboard expose les percentiles p50, p90, p95 et p99 des lectures ponctuelles. [Rapport et données](benchmarks/aws-direct-reads-8k-2026-11-28.md) |
| Recherche côté client | REM-142 à REM-145 et REM-147 à REM-151 sont terminées dans Linear. Cela couvre les filtres, facettes, postings, BM25, kNN filtré, fusion hybride, motifs et parcours client. REM-146 et REM-155 couvrent la visibilité pendant les transferts et le rafraîchissement partiel. [Empreintes](protocol/subtree-fingerprint.md) · [Campagne de recherche](benchmarks/search-campaign.md) |

## Travaux techniques ouverts

| Story | État Linear | Mesure ou travail restant |
| --- | --- | --- |
| [REM-85](https://linear.app/remi-henriot/issue/REM-85) · linéarité par machine | En cours | Le 8k mixte qualifie une configuration sur dix machines. Le run mixte à 90 machines a atteint environ 34,3k ACK/s au palier 64k, avec saturation de la file du générateur et audit interrompu. La courbe comparable 16 → 32 → 64 → 128 machines reste à mesurer avec le générateur corrigé, par machine et sous un budget fixé. [Analyse du banc mixte](benchmarks/README.md) |
| [REM-157](https://linear.app/remi-henriot/issue/REM-157) · lecture vérifiée pendant handoff | En cours | Les correctifs limitent le refus d’empreinte aux régions concernées et ajoutent une preuve pour une zone de profondeur maximale déjà installée. Le rejeu des versions intégrées a vérifié 480/480 ACK et observé 64 lectures servies par le receveur avant la fin du join. P99 ACK → lecture vérifiée de 42,22 ms. Le rejeu IVF sur un préfixe court a vérifié 466 versions et relève un p99 de 384,14 ms. Les empreintes inconnues avant chargement expliquent 323 des 329 reprises. [Rejeux](benchmarks/verified-read-handoff-2026-11-28.md) |
| [REM-152](https://linear.app/remi-henriot/issue/REM-152) · comparatif de recherche | En cours | Faiss et le SDK ont été comparés en mémoire sur SIFT 100k et 1M, à rappel identique. Turbopuffer a été mesuré sur les mêmes requêtes, avec une mesure séparée de récupération d’une sélection préfiltrée. Reste une session adaptative de bout en bout avec acquisition des pages DPIP et rappel comparable. [Résultats](benchmarks/search-comparison-2026-11-28.md) |
| [REM-158](https://linear.app/remi-henriot/issue/REM-158) · IVF incrémental | En cours | Sur 24 lots de 64 ajouts, 1,062 ms par lot en médiane contre 1 056,646 ms avec reconstruction, à classements identiques. Reste la dérive longue sous lectures, avec coût de changement de centroïdes. [Résultats](benchmarks/search-comparison-2026-11-28.md#ajouts-ivf-avec-centroïdes-fixes) |
| [REM-154](https://linear.app/remi-henriot/issue/REM-154) et [REM-156](https://linear.app/remi-henriot/issue/REM-156) · Bloom et revalidation | Backlog | Comparer les Bloom compacts aux compteurs IXB2, puis mesurer le coût d’actualisation d’une coupe sur 100k et 1M de documents sous écritures voisines ou locales. |

## Ouverture, démo et diffusion

- [REM-113](https://linear.app/remi-henriot/issue/REM-113), [REM-114](https://linear.app/remi-henriot/issue/REM-114) et [REM-116](https://linear.app/remi-henriot/issue/REM-116) sont en cours. Les dépôts Core, SDK et Papers sont publics. Pour clôturer le parcours Docker, Linear demande trois essais externes autonomes en moins de cinq minutes. [Démarrage Core](getting-started.md) · [Série DPIP](https://github.com/indexus/papers/tree/main/series-2026)
- [REM-107](https://linear.app/remi-henriot/issue/REM-107) suit l’expérience Anglet. [REM-115](https://linear.app/remi-henriot/issue/REM-115) et [REM-117](https://linear.app/remi-henriot/issue/REM-117) suivent la diffusion et restent en cours dans Linear.

Les statuts et critères de clôture vivent dans Linear. Cette page relie leur état aux preuves techniques à la date indiquée. Les mécanismes sont décrits dans [l’architecture](architecture/README.md) et [le protocole](protocol/README.md). Les configurations et résultats détaillés restent dans [les benchmarks](benchmarks/README.md).
