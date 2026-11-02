# 08 — Control plane P2P et ballons d'essai

## 1. Principe

Aucune décision de production ne doit dépendre d'un état global du cluster.

Le protocole autorise trois niveaux de connaissance :

1. **locale** — machine / vnode ;
2. **régionale exacte** — explicitement collectée par un scout ;
3. **échantillonnée** — offres de ressources via la DHT.

L'état global n'existe que dans le simulateur en tant qu'oracle de mesure.

## 2. Resource offers pour MOVE

Les hosts avec du headroom publient un petit `ResourceOffer` sur quelques IDs-annuaire déterministes dans la DHT :

```text
machine_id
available_disk
available_write
available_network
active_handoffs
offer_generation
TTL
```

Une machine lourde interroge 1–8 annuaires et contacte les candidats pour réserver atomiquement les ressources.

Dans le micro-benchmark synthétique, 1–4 annuaires suffisent déjà à obtenir une pression finale très proche de l'oracle omniscient.

## 3. Summary tree distribué

Chaque skeleton cell publie un `CellSummary`. Les parents peuvent agréger les deux enfants.

Un scout ouvre progressivement le trie :

```text
Summary(p)
  ↓ opportunité ?
Summary(p0), Summary(p1)
  ↓
exact member census seulement pour la région finalement étudiée
```

Cela limite la connaissance exacte à une petite région.

## 4. Ballon

Un ballon est un calcul sans autorité :

```text
BalloonProposal {
  region_prefix
  base_member_digest
  aggregate_watermark
  keep_vnodes
  remove_vnodes
  optional_new_anchors
  preferred_hosts
  machines_to_drain
  expected_copy
  expected_pressures
  score
}
```

Il peut proposer des « vols » internes à la région fermée ; aucune zone extérieure ne doit changer d'owner.

## 5. Scout déterministe

Pour `(region, digest, maintenance_window)` :

\[
Scout=\arg\min H(region||digest||window||vnodeID)
\]

Pas de leader permanent. Si le scout meurt, le lease expire puis un autre reprend.

## 6. Collisions de ballons

Les sous-arbres Patricia fermés sont laminaires : ils sont disjoints ou imbriqués.

- disjoints → MAY préparer/committer en parallèle ;
- parent/enfant → MUST être sérialisés.

Un `RegionalLease` protège les mutations topologiques ; le `HandoffScheduler` protège les ressources physiques.

## 7. Member digest

Un ballon parent doit devenir stale si un descendant change.

\[
Digest(R)=H(sorted\ active\ vnode\ IDs\ under\ R)
\]

Revalidation immédiate avant intent durable.

## 8. Priorité

`HOT > COLD`.

Un ballon en TRIAL/PREPARE peut être abandonné sans conséquence logique. Après durable intent/fence, on termine ou recover.

## 9. Convergence

Un plan froid fixe doit réduire une fonction potentielle lexicographique, par exemple :

\[
\Phi=(machines\ to\ drain,workers\ to\ remove,placement\ distance)
\]

Sous fenêtre quiescente, le plan termine. Si le monde change, on jette le target et on replanifie depuis l'état réellement actif.

## 10. Escalade du rayon

Le ballon naturel vient du visibility horizon du mesh. S'il n'y a pas d'amélioration mais que la fragmentation régionale reste élevée, le scout teste le parent, puis le grand-parent.

L'optimum global reste un oracle / fallback rare, pas un service central nécessaire au fonctionnement sain.
