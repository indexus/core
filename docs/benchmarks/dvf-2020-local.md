# DVF maisons 2020 sur trois nœuds HTTP locaux

Campagne du 3 novembre 2026, Mac M1 Pro / 16 Gio. Source : dix fichiers
`2020_part_*.csv` du jeu local Himo. Le choix utilisateur est de compléter les
ventes de maisons, avec le filtre existant : Maison, Vente, identifiant présent,
coordonnées finies, prix positif. Les autres catégories DVF sont exclues.

Les 3 522 100 lignes sont datées de 2020 ; 681 379 lignes éligibles donnent
546 278 ventes distinctes après regroupement par mutation et prix. Les cinq
métriques sont prix, surface totale, prix/surface (dénominateur 1 si nul),
latitude moyenne + 90 et longitude moyenne + 180.

Les 50 000 ventes initiales sont préservées avec leurs positions légèrement
randomisées par le chargeur historique. Les 496 278 ajouts utilisent des positions
moyennes déterministes et une identité de requête stable. L'import peut reprendre
après interruption sans appliquer une vente deux fois. Aucun disque n'est reset.

## Coûts révélés et corrections

Les chemins spatiaux ont seize caractères et beaucoup de préfixes unaires.
À ce volume, les caches dérivés et leurs parcours deviennent coûteux :

- `4e136a1` : les contributions enfants utilisent une tranche triée compacte,
  en conservant remplacement par version et ordre lexical de sommation. Le
  microbenchmark unaire passe de 1 216 à 384 octets alloués par opération ; ce
  résultat isolé n'est pas une réduction équivalente de la RSS du nœud.
- `f67ec14` : `/status` lit les comptes de propriété de la mesure d'arrière-plan,
  sans rescanner Bolt à chaque rafraîchissement du dashboard. Les planificateurs
  conservent leur lecture durable fraîche. Ces compteurs de supervision sont
  éventuellement périmés et ne constituent pas un audit de données.
- `86b8f77` : les exports de réparation vers un parent distant utilisent un index
  des seules frontières entre propriétaires. Il est reconstruit au changement du
  digest de membres et complété à la création des zones. Les valeurs et versions
  sont lues dans les zones courantes sous le même verrou. Les requêtes explicites
  de positions et les exports sans parent gardent leur comportement précédent.

L'index est uniquement dérivé : il ne donne aucun droit d'écriture. Un oracle
conservant le scan complet vérifie les mêmes contributions, y compris les zéros,
après ajouts, mises à jour, changement de membres et placement local. Le
microbenchmark chaud à environ 70k préfixes inclut des frontières non vides ; il
mesure le parcours/export, pas la reconstruction, le réseau ou l'ingestion globale.
Le scan oracle y construit aussi une map pour comparer les contributions : son
ratio ne doit pas être présenté comme un gain de débit du protocole.

La dernière tranche s'améliore après déploiement, avec des fenêtres de p95 de
quelques dizaines à quelques centaines de ms. Cette observation inclut un
redémarrage et une moindre concurrence de tests ; elle n'isole pas l'effet de
chaque correction et ne constitue pas un benchmark comparatif de toute l'année.

## Routage et contrôle indépendant

L'oracle utilise `protocol.DecodeName` et `protocol.NewZoneKey` en Go. Les noms de
nœuds utilisent l'alphabet du protocole, distinct de base64url. Un premier plan
externe utilisait le mauvais décodeur pour les pairs : le protocole routait
correctement, mais certaines requêtes entraient par un pair supplémentaire.
Le port d'entrée a été corrigé après vérification que les 546 278 corps HTTP et
identités de requête étaient identiques. La répartition attendue est :

| Nœud / port P2P | Ventes |
| --- | ---: |
| Bootstrap / 21000 | 105 959 |
| local-0 / 21010 | 98 601 |
| local-1 / 21011 | 341 718 |
| Total | 546 278 |

L'audit compare chaque identifiant, position, métrique et propriétaire au corpus
indépendant. Les comptes d'agrégation doivent être exactement égaux ; les sommes
flottantes utilisent `math.fsum` comme référence avec tolérance max(1e-6, 128 ULP).
Les relectures strictes rafraîchies passent par les trois entrées du réseau.
Les reçus sont aussi inspectés directement dans Bolt, nœuds arrêtés, puis les
mêmes disques et identités sont redémarrés pour un audit exhaustif.

## Périmètre et limites

Trois processus natifs avec HTTP, Bolt et fsync, sur une seule machine. Budget de
données encodées 3 Gio/nœud, GOMAXPROCS=4, cibles souples de mémoire Go 2/2/4 Gio.
Autoscale et compaction désactivés pour garder les trois nœuds demandés. L'issuer
sert à authentifier les clients ; il ne valide pas l'autorité des zones.

La distribution fixe est asymétrique. Cette campagne ne démontre ni équilibrage
automatique, ni débit WAN, ni scalabilité physique linéaire. Les redémarrages
volontaires interrompent temporairement le service. La mémoire des préfixes
profonds reste un coût à réduire ; aucune purge de reçus ou d'histoire d'autorité
n'est introduite.

Preuves et commandes de reprise :
`Cockpit/outputs/indexus-dvf-full-2026-11-03/README.md`.
