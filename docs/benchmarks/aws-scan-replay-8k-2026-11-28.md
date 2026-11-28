# Rejeu AWS à 8 000 écritures/s après optimisation des scans

Campagne `aws-8k-scan-1128-191142` sur Core et générateur `e021e95d`,
à Paris, H3 et EBS. Le scénario reprend les paliers de 45 s du
[banc de référence](aws-direct-reads-8k-2026-11-28.md) avec les mêmes
types de machines, la même graine et le même générateur de données.
Quatre hôtes de données et seize vnodes au démarrage, dix hôtes au plafond,
un générateur, 500 lectures ponctuelles/s visées. Les adresses de départ
ont été régénérées, ce qui peut changer la répartition des écritures et
les transferts.

| Palier offert/s | ACK/s | p99 écriture (ms) | p99 depuis l’arrivée prévue (ms) | Lectures réussies/s | p50 / p90 / p95 / p99 lecture (ms) |
| ---: | ---: | ---: | ---: | ---: | --- |
| 2 000 | 1 999,6 | 16,384 | 32,768 | 499,2 | 0,512 / 1,024 / 2,048 / 4,096 |
| 4 000 | 4 000,1 | 16,384 | 32,768 | 499,1 | 0,512 / 1,024 / 2,048 / 4,096 |
| 8 000 | 8 000,0 | 16,384 | 32,768 | 500,3 | 0,512 / 1,024 / 2,048 / 4,096 |

Les valeurs sont des bornes hautes des classes des histogrammes.
Au palier de 8 000/s, le p99 d’écriture reste dans la même classe qu’au
banc de référence et le p99 de lecture passe de 8,192 à 4,096 ms.
Avec une passe de chaque version et des adresses de départ différentes,
la variation ne peut pas être attribuée entièrement au code. Le
[banc local](fingerprint-allocations-2026-11-28.md) isole le gain de
parcours lorsque les plages de segments sont disjointes.

Les 908 164 écritures de charge ont été acquittées après vidange.
Aucune écriture écartée ni tentative finale épuisée. L’audit relit les
512 clés échantillonnées sans erreur, rapproche les totaux de 257
collections avec 908 216 ACK incluant les sondes et trouve zéro double
propriétaire. 102 vnodes observés. Le dernier relevé montre zéro
transfert ouvert et zéro gel. La durée sans écrivain maximale
journalisée par lot est de 122 ms, contre 116 ms au passage de référence.

Le calcul EC2 est estimé à **0,42 USD**, hors EBS et réseau. La suppression
des onze instances, des volumes, du bucket et des ressources réseau a été vérifiée.

[Mesures, configuration et nettoyage](aws-scan-replay-8k-2026-11-28.json)
