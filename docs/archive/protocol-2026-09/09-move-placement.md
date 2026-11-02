# 09 — MOVE et placement physique multi-ressources

## 1. Objectif

Le placement doit équilibrer simultanément :

- disque réel ;
- writes applicatifs ;
- mirror/staging ;
- network copy ;
- éventuellement CPU/mémoire.

Une pression simple :

\[
P(m)=\max(
Disk_m/C,
Write_m/H,
Network_m/B
)
\]

## 2. MOVE admissible

`MOVE(v,A→B)` :

- ne change pas `id(v)` ;
- ne change aucun owner XOR ;
- doit réserver le staging sur B ;
- suit le même protocole de handoff physique ;
- ne libère réellement le disque de A qu'après GC du residual.

## 3. Hot scale

Une machine neuve ne doit pas recevoir tous ses vnodes depuis le même hotspot.

Le planner cherche un bundle :

```text
new M:
  hot vnode from region A
  hot vnode from region C
  medium/froid vnode from region B
```

avec :

\[
Disk\approx70-85\%C
\]

et :

\[
Write\approx65-80\%H
\]

afin de garder du headroom.

## 4. Donor avec residual

Une machine qui a déjà un gros handoff outbound ne doit pas être vidée en boucle : déplacer un vnode convertit owned → residual sans libérer immédiatement `liveLoad`.

Règle pratique : geler les nouveaux MOVE disk-driven depuis un donor avec residual important, sauf urgence write.

## 5. Cold drain

À froid, choisir une machine à rendre vide est plus utile que déplacer indépendamment le vnode le plus lourd.

Le score doit inclure :

- réduction de pression ;
- progrès vers machine vide ;
- coût copie ;
- alignement avec target ballon ;
- contention de handoff.

## 6. Ballon + placement conjoint

Le ballon choisit pour chaque cellule :

- survivor logique ;
- host préféré ;
- workers à supprimer ;
- machines à drainer.

Si un vnode de la cellule existe déjà sur le host cible, le garder évite un MOVE futur. Sinon, créer/préparer directement le futur anchor sur le host cible peut être moins coûteux que `workers → old anchor → MOVE anchor`.

Les simulations multi-seed du dossier ont observé ~0.58 M items copiés en médiane avec plan conjoint contre ~2.01 M pour « compacte puis repack » sur le workload concerné.

## 7. Ne pas forcer le dernier host

Passer de 17 à 16 machines peut coûter disproportionnellement plus cher que 18→17. Le PhysicalCompactor SHOULD comparer le coût d'éteindre une machine supplémentaire au bénéfice économique/opérationnel.

`M*` est un lower bound, pas une obligation permanente.
