# Première campagne — 22 septembre 2026

Cette campagne qualifie le banc et ses oracles sur de petits volumes. Elle ne mesure pas une limite de production. Transport mémoire, stockage Bolt réel, un vnode par nœud, même machine darwin/arm64 à 8 CPU, Go 1.26.0. Deux nœuds initiaux, un join à mi-charge, seed 22, quatre workers, file de 64, budget encodé 64 Mio par nœud. Paliers de même nombre d’opérations : 50, 200, 500 op/s ; replay automatique à 25 %.

Les quatre profils à 100 opérations passent avec 100 ACK. Résultats à 500 opérations :

| Profil | ACK rapide | Refus file rapides | ACK à 25 % | Refus file à 25 % |
| --- | ---: | ---: | ---: | ---: |
| optimistic | 319 | 181 | 500 | 0 |
| normal | 330 | 170 | 500 | 0 |
| pessimistic | 327 | 173 | 500 | 0 |
| adversarial | 324 | 176 | 495 | 5 |

Aucune violation des garanties contrôlées, aucun refus de capacité et aucune erreur inattendue dans cette matrice. Le replay adversarial conserve cinq refus de file à 25 %. Un replay supplémentaire du même dataset à 10 % (5, 20, 50 op/s) acquitte les 500 opérations, sans refus ni erreur d’audit. Cela indique une sensibilité au débit ; cela ne prouve pas l’absence de bug de concurrence.

Une campagne précédente, avec les mêmes paramètres de charge, avait réussi les quatre replays à 25 %. La différence du scénario adversarial confirme que le seed ne fixe pas l’ordonnancement concurrent. Ne pas tirer de plafond de débit d’un seul run.

## Capacité insuffisante

Avec un nœud, sans join, budget encodé de 512 octets et 16 opérations adversariales : 16 refus de capacité, zéro refus de file, zéro ACK, aux débits de 200 puis 50 op/s. Le banc classe cette situation comme pression persistante, sans inventer de corruption. Ce scénario vérifie un budget encodé insuffisant dès la première écriture, pas un système de fichiers physiquement plein.

## Vérification et corrections

- Le premier essai révélait un défaut du banc : un refus temporaire du miroir pendant le join était traité comme définitif. La reprise est désormais bornée et comptabilisée.
- L’oracle détecte un payload acquitté puis volontairement corrompu dans un test séparé.
- Une violation de sécurité reste classée bug même si le replay lent passe.
- Après la campagne, le comptage des arrivées par intervalle a été corrigé pour inclure celles qui surviennent pendant l’observation. Un test vérifie que l’intégrale du débit observé retrouve toutes les arrivées. Les anciens rapports restent conservés : leur courbe de débit peut sous-compter ces arrivées ; les totaux d’ACK et de refus ci-dessus ne sont pas concernés.
- Le CSV est parsé à partir des mêmes octets que son empreinte, sans seconde lecture susceptible de changer.

Les tests courts du dépôt, les tests du banc avec détection de races et son analyse statique passent. Les simulations longues ne sont pas relancées dans cette campagne ; les tests existants de fautes restent indépendants. Les rapports HTML ont été contrôlés dans le navigateur.

## Artefacts et mesure du changement

Sorties locales conservées, hors Git :

- `.local/benchmarks/final-validation/index.html` : huit runs et quatre replays ;
- `.local/benchmarks/adversarial-10pct/index.html` : replay supplémentaire ;
- `.local/benchmarks/disk-pressure/index.html` : deux runs de capacité insuffisante.

Ce changement ajoute un banc indépendant ; il ne constitue pas une réduction du runtime. Aucun fichier du protocole de production n’a été modifié pour faire passer les charges. Mesure en lignes physiques, commentaires et lignes vides inclus :

- banc et commande : 974 lignes ajoutées ;
- tests : 156 lignes ajoutées ;
- simplification isolée de la lecture CSV : −4 lignes nettes, une lecture au lieu de deux.

Le guide [README](README.md) décrit la reproduction, les courbes, leurs limites et les dimensions suivantes.
