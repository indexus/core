# 14 — Résultats de simulation et graphes

> Ces résultats valident un **modèle**, pas encore l'implémentation Go réelle. Les chiffres doivent être reproduits dans un simulateur versionné.

## 1. Élasticité globale

![Throughput global](figures/indexus_global_throughput.png)

Les scénarios normal et skewed suivent la rampe de writes après expansion machine/vnode. Le scénario adversarial montre volontairement la chute imposée par une zone atomique à 20 % des writes.

![Machines](figures/indexus_global_machines.png)

Le mesh monte vers 18–20 machines lors du pic puis redescend vers 9–10 lorsque dataset et trafic baissent. Le lower bound final de la simulation était autour de 9 machines.

![Vnodes](figures/indexus_global_vnodes.png)

Les vnodes passent d'environ 34 à ~57–59 sous chaleur, puis se compactent vers ~33–38. Le simple lower bound `N/S` final est ~24 : le surplus représente la géométrie, l'hystérésis et la réserve W1.

## 2. Horizontal write scaling

![Scaling write](figures/indexus_write_scaling_curve.png)

Post-stabilisation, les workloads diffus / geo-skew / multi-hot atteignent typiquement ~98–99.9 % de `M×H` avec assez de granularité.

![Efficiency](figures/indexus_write_scaling_efficiency.png)

Les workloads atomiques plafonnent à `H/p_max` : 20 % → ~5H, 35 % → ~2.86H.

![Vnode resolution](figures/indexus_dynamic_insert_vnode_resolution.png)

Sur un skew géographique à 16 machines, trop peu de vnodes empêchent d'exploiter les capacités physiques ; augmenter la résolution logique restaure ~1.5 M/s.

## 3. Dynamic insert autoscaling

![Dynamic throughput](figures/indexus_dynamic_insert_throughput.png)

La capacité apparaît par marches : provisionner une machine ne suffit pas, il faut y activer des vnodes via handoff.

![Dynamic machines](figures/indexus_dynamic_insert_machines.png)

Le scaler monte de 4 vers ~18 hosts pendant la rampe puis peut recompacter vers ~16 après stabilisation.

## 4. Handoff

![Mirror convergence](figures/indexus_mirror_convergence.png)

Le temps de convergence diverge lorsque `ρ→1`.

![Staging capacity](figures/indexus_handoff_staging_capacity.png)

Ne pas compter staging/reservation rend les handoffs concurrents rapidement unsafe. Dans le Monte-Carlo associé, 4 handoffs concurrents dépassaient C dans ~69 % des runs sans réservation persistante, 6 dans ~95 %, 8 dans ~99.7 % ; 0 dans le modèle avec réservation.

### Consistance

CSV `data/indexus_read_consistency_checks.csv` :

- 50 000 safe batch handoffs : 0 failure ;
- sans freeze : 10 000 / 10 000 failures ;
- activation avant receiver F : 10 000 / 10 000 failures.

## 5. P2P strict

![P2P local view](figures/indexus_p2p_local_view_balance.png)

Dans un test 32 machines / 224 vnodes, le planner utilisant uniquement ses informations locales + quelques directories P2P se rapproche rapidement de l'oracle global de mesure. L'oracle n'est jamais utilisé par la décision P2P.

## 6. Balloons et compaction

![Joint placement](figures/indexus_balloon_joint_vs_blind.png)

Sur le workload testé, choisir topologie froide et placement cible ensemble réduit la copie médiane d'environ 2.01 M à 0.58 M items (~3.5×).

![Balloon activity](figures/indexus_global_balloons.png)

Beaucoup de trials peuvent être lancés ; seuls les plans conflict-free et toujours valides committent.

![Balloon coordination](figures/indexus_balloon_collision_coordination.png)

Monte-Carlo de coordination Patricia : les conflits parent/enfant sont rejetés ; hot preemption invalide les cold plans. La variante naïve produit de nombreux commits devenus invalides.

## 7. W1 skeleton

Les simulations adversariales précédentes montrent le compromis : un `S/C` plus petit crée davantage d'anchors mais souvent moins de churn et de workers temporaires, sans augmenter nécessairement les machines.

Les fichiers bruts associés sont dans `data/` pour permettre de recalculer les tableaux et courbes.
