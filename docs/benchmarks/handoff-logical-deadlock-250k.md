# Deadlock logique du moving — autopsie 250k pessimistic 96-bit

Date: 2026-09-23 · run `.local/benchmarks/scale-pess-250k-96bit/`

## Verdict

Le trafic XOR est déjà réparti (~10 % max share). Le soulagement échoue
parce qu’un **seul join** (spawn #15, `m0-v1` → `m7-v15`, donate 7601) reste
bloqué **361,8 s** et ne termine **qu’après `offered=0`**. Ce n’est pas un
mutex : c’est un cycle entre miroir tiède (ρ), fence `ErrFrozen`, `maxJoin=1`
et générateur open-loop.

## État pré-file (reproductible)

Dernière fenêtre calme avant l’emballement de la file :

| Champ | Valeur |
| --- | ---: |
| `t` | ≈ 290,1 s |
| vnodes / machines | 15 / 8 |
| queue | 58 |
| pending transfers | 1 |
| offered / ACK | 594 / 550 /s |
| donor `m0-v1` | 11 437 rows |
| target `m7-v15` | 0 live (apparaît ~t=293) |
| plan donate / keep | 7601 / 3642 |
| max row share | 10,1 % |

Constante Go : `ObservedPreFill250k` dans
`internal/mesh/handoff_stall_repro_test.go`.

Ensuite : spawn à **t=295,2** → `JoinSeconds=361,82` → fin ~t=652, quand la
charge offerte est déjà à zéro depuis ~t=442.

## Cycle

1. **Scaler** `maxJoin=1` : le donneur est dans `joiningHosts` → aucun autre
   split.
2. **Join warm** : `copyAndMirror` pendant que la source reste writable.
3. **Sous 600–900/s** le backlog miroir croît → `ErrRhoDiverged` →
   `spawn()` retry infini (`knownTransient`).
4. **Quand le gel passe** : `PrepareCausal` fence la région donate →
   `ErrFrozen` sur ces writes ; keep-half du même disque reste live et enfle.
5. **Post-freeze** stage/install sous latence 50 ms : un échec **ne thaw pas**.
6. **Générateur** : backoff `ErrFrozen` ≤ 200 ms + file open-loop → 32 767 ;
   flush Bolt → ~32 s.
7. **Escape** : volume épuisé (`offered=0`) → miroir converge / install land.

## Harness

```bash
# Demi-cycles unitaires (rapides)
go test ./internal/mesh \
  -run 'TestDivergentMirrorKeepsSourceWritable|TestLogicalDeadlock_|TestObservedPreFill' \
  -count=1 -v

# Canvas d’autopsie
# canvases/handoff-logical-deadlock-250k.canvas.tsx
# canvases/traffic-pressure-250k.canvas.tsx
```

Recette banc (même forme, plus lente) :

```bash
go run ./tools/benchmark -profiles pessimistic -volumes 40000 \
  -rates 300,600,900 -summaries -machines 0 -latency-ms 50 \
  -machine-slots 2 -machine-service-ms 2 -items-per-vnode 10000 \
  -max-vnodes-per-machine 5 -max-machines 0 -workers 256 \
  -queue 32767 -storage durable-batch \
  -out .local/benchmarks/handoff-stall-repro
```

## Pourquoi le scaler bloquait : il attendait ce que le protocole ne demande pas

Le protocole est incrémental. `Service.Join` publie l’activation dès qu’**un**
grant installé rencontre la cellule (ACT-1) ; les writes routent vers le
joiner, les régions pas encore détenues sont forwardées au holder courant. Mais
`Join` ne **retourne** `nil` qu’à couverture complète, et le scaler du banc
attendait ce retour de façon synchrone dans `spawn()` en tenant `maxJoin=1`.
Il confondait « le vnode existe et route » avec « le vnode a fini d’avaler sa
moitié ». Sous charge, la porte ρ du miroir tiède rend cette couverture lente
(voire refusée tant que le backlog croît) : un seul join tenait tout le scaling.

Un « budget de join » (v1/v2, 23/09) était un pansement sur cette confusion,
et biaisé par la simulation : 20 lots × 50 ms de latence injectée × 4 rounds,
en concurrence avec 900 writes/s sur 2 slots machine — une constante en
secondes mesure le modèle réseau du banc, pas le travail. Pire, la v1
libérait le donneur avec le slot : `splitID` recalculait le même fork et
ouvrait un second membre du même nom (`1W40…` ×3, `3640…` ×2, `owners=2`,
résumés jamais convergés, 32 251 refus).

## Fix appliqué : le scaler suit le protocole

- **Fin de spawn = activation visible.** `spawn()` ouvre le membre, lance
  `Join` en arrière-plan (`meshNodes.reacquire`, backoff 20 ms → 5 s) et
  retourne dès que le joiner apparaît dans sa vue. Le slot se libère sur un
  événement du protocole, pas sur un timer.
- **Éligibilité du donneur = son dernier joiner est dans sa vue** (`lastJoiner`,
  testé sur la vue même passée à `splitID`). C’est la garde anti-doublon du
  protocole : `Guard(D) = 1 + LCP(D, J) = fork+1`, donc le prochain fork est à
  un bit plus profond et diffère de `J`.
- **Zones comptées = zones que la vue attribue encore au donneur**
  (`ownedZones`) : les lignes en partance avec le joiner précédent ne
  déclenchent pas un second split pour la même charge.
- **Couverture = arrière-plan**, comme en production (`Join` au boot du nœud,
  puis `Refresh → Rebalance`). `scaling.stop()` attend `v.acquired` avant
  l’audit ; `closeMesh` attend `acquiring`.
- Orphelin (acquisition terminée en erreur non-transitoire) ⇒ `reacquire` du
  membre existant, jamais un second membre.
- Supprimés : `joinBudget`, `maxInFlight`, `acquiringHosts`, `continueJoin`.

### Machine d’états par hôte donneur

```
IDLE ── pick (slot libre, dernier joiner visible) ──▶ ACTIVATING, joining=1
ACTIVATING ── activé / échec ───────────────────────▶ IDLE, joining=0
```

La couverture du joiner et l’apprentissage de la vue par le donneur sont des
processus indépendants du bookkeeping.

### Vérifications

| Test | Propriété |
| --- | --- |
| `TestScalerBookkeepingStateGraph` | 55 états, 164 arêtes, 2 hôtes : I1 `joining` = goroutines spawn ∈ {0,1} ; I2 busy ⇔ en attente d’activation ; I3 aucun résidu aux 25 états quiescents ; un donneur peut splitter pendant qu’un autre joiner couvre encore |
| `TestSplitIDNeverRepeatsForkOnceJoinerIsInView` | sur `protocol.View` : `Guard` monte au-delà du fork, `ownedZones` filtre les zones cédées, `splitID` ne redonne jamais le même ID (zones filtrées ou non) |
| `TestScalerActivationReturnsEarlyAndForksStayUnique` | run réel : noms uniques, chaque joiner couvert avant l’audit, `Couverture ≥ Activation`, `pass`, 0 écart, 0 conflit d’owner au dernier échantillon |

Rapport : colonnes « Activation (s) » et « Couverture (s) » remplacent « Join (s) ».

## Ce qui reste ouvert

- Sous 900–1200/s + 50 ms, la couverture d’une moitié de ~10 k lignes reste
  lente : le joiner actif prend les writes des régions détenues, le reste est
  forwardé au donneur qui grossit jusqu’à ce que ρ laisse geler. Limite du
  handoff, plus du scaler — et sans constante magique.
- Race préexistante corrigée au passage : `run.go` ajoutait à
  `result.OperationalErrors` hors `mu` pendant que l’observateur y écrivait.
- Ne pas masquer par de la backpressure générateur soft.
