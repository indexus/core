# 11. Algorithmes de référence

Ce fichier donne des algorithmes volontairement simples. La production peut optimiser les structures de données, mais pas changer leur sémantique.

## A. Owner

```text
Owner(zone, view):
    assert view.active not empty

    best = first(view.active)

    for vnode in view.active[1:]:
        if XOR(zone.ID, vnode.ID) < XOR(zone.ID, best.ID):
            best = vnode

    return best
```

Entrées autorisées :

```text
zone.ID
view.active
```

Aucune capacité, heat, machine ou ChildMarker.

---

## B. Merge topology CRDT

```text
Merge(local, delta):
    for op in delta.activationOps:
        if op.ID already known:
            continue

        validate immutable op
        store op

    local.frontier = join(local.frontier, delta.frontier)
    rebuild/update materialized active set
```

Le merge doit être :

```text
commutative
associative
idempotent
```

---

## C. Anti-entropy tick

```text
AntiEntropy(peer):
    mine  = topology.Frontier()
    theirs = peer.ExchangeFrontier(mine)

    missingForPeer = topology.DeltaSince(theirs)
    missingForMe   = peer.DeltaSince(mine)

    peer.Merge(missingForPeer)
    topology.Merge(missingForMe)
```

Si le frontier du peer est trop ancien pour le journal local :

```text
send materialized checkpoint + frontier
```

---

## D. Validation d'un ADD plan

```text
ValidatePlan(baseView, plan, zones):
    nextView = ApplyAdds(baseView, plan.Adds)

    changes = []

    for zone in zones:
        old = Owner(zone, baseView)
        new = Owner(zone, nextView)

        if old != new:
            changes.append(zone, old, new)

    return ValidatedPlan(
        BaseFrontier = plan.BaseFrontier,
        Adds         = plan.Adds,
        Changes      = changes,
    )
```

Les predictions du planner ne sont jamais autoritaires.

---

## E. Revalidation avant cutover

```text
Revalidate(validated):
    current = topology.Current()
    next    = ApplyAdds(current, validated.Adds)

    now = OwnershipDiff(current, next)

    if not subset(now.zones, validated.baseChangedZones):
        return REPLAN

    for change in now:
        head = authority.Current(change.Zone)

        if preparedAuthorityHead(change.Zone) != head:
            return REBASE_HANDOFF

    return now
```

L'inclusion vient de la monotonie des ADD.

---

## F. Prepare handoff

```text
Prepare(zone, donor, receiver):
    expectedHead = AuthorityHead(zone)

    under zone gate:
        OpenMirror(zone, receiver)
        S = CurrentSeq(zone)
        snapshot = ImmutableSnapshot(zone, S)

    Copy(snapshot, receiver)

    while mirror backlog not converged:
        DrainMirror()

        if authority.Current(zone) != expectedHead:
            return STALE

        if rho persistently >= 1:
            return MIRROR_DIVERGING

    return PREPARED(S, expectedHead)
```

Le donor continue à ACK les writes pendant PREPARED.

---

## G. Bottom-up preparation

```text
PrepareDAG(dag):
    while nodes remain:
        ready = nodes whose changed children are PREPARED

        start as many ready nodes as capacity/network budgets allow

        wait for progress
```

Un enfant non changé ne bloque pas son parent.

---

## H. Cutover d'un component

```text
Cutover(component):
    changes = Revalidate(component.plan)

    freeze changed zones bottom-up/in parallel by level

    for zone in changes:
        F = Freeze(zone)
        FlushMirrorThrough(zone, F)

        assert receiver.AppliedSeq(zone) >= F

    for zone in changes:
        cert = authority.Transfer(
            expectedHead = component.expectedHead(zone),
            from         = currentHolder,
            to           = target,
            barrier      = F,
        )

        receiver.Persist(cert)
        receiver.AckAuthority(cert)

    op = ActivationOp(
        Adds      = component.Adds,
        Context   = topology.Frontier(),
        Component = component.ID,
    )

    topology.Publish(op)

    for zone in changes:
        donor.MarkForwardOnly(zone)
        ReplayParkedToAuthority(zone)
```

Le publish topology ne remplace pas le transfert d'autorité.

---

## I. Authority transfer

```text
Transfer(zone, expectedHead, to, F):
    lock authority(zone)

    current = durableCurrentHead(zone)

    if current != expectedHead:
        return STALE_HEAD

    if current already has successor:
        return ALREADY_TRANSFERRED_OR_CONFLICT

    cert = Certificate(
        Previous = Hash(current),
        From     = current.Holder,
        To       = to,
        Barrier  = F,
    )

    persist cert
    fsync / durable commit

    return cert
```

Le `persist` précède l'autorisation du receiver.

---

## J. Write path

```text
Write(zone, mutation):
    hint = topology.Current().Owner(zone)

    if hint != self:
        return Forward(hint)

    holder = authority.Current(zone)

    if holder != self:
        return Forward(holder)

    return ApplyLocalMutation(zone, mutation)
```

Une optimisation peut résoudre l'authority avant le topology hint, mais jamais l'inverse en termes de safety.

---

## K. Read path

```text
Read(zone):
    holder = authority.Current(zone)

    if holder == self:
        return ReadAuthoritative(zone)

    return Forward(holder)
```

Residual interdit.

---

## L. Forwarding

```text
Forward(target, request):
    if target already in request.trace:
        return RESYNC_REQUIRED

    response = Send(target, request.withHop(target))

    if response contains topology delta:
        topology.Merge(response.delta)

    if response contains authority certificates:
        authority.Merge(response.certificates)

    return response
```

Un hop limit expiré produit une erreur/resync explicite, jamais un résultat vide.

---

## M. Safe GC

```text
CanGC(zone, transfer):
    return (
        receiver.DurableThrough(transfer.Barrier)
        and receiver.HasAuthorityCertificate(transfer)
        and ActivationDurableOrReconstructible(transfer.Component)
        and donor.IsDurablyForwardOnly(zone)
    )
```

Puis seulement :

```text
DeleteResidual(zone)
ReleaseResidualCapacity(zone)
```

---

## N. HotTrie planner

```text
PlanHotSplit(D):
    guard = 1 + max LCP(D, every other active vnode)

    candidates = BuildSafeForkCandidates(D, guard)

    for c in candidates:
        estimate relief, bytes, rho, ETA

    rank by pressure-specific score

    chosen = smallest prefix of ranked candidates
             that relieves target pressure

    if none:
        return ErrSafeSplitInsufficient

    return TopologyPlan(Adds = chosen)
```

La sortie passe toujours par `ValidatePlan`.

---

## O. Autoscale

```text
EvaluateMachine(machine):
    pressure = Observe(machine)

    if placement-only pressure can be solved by MOVE:
        return MOVE

    donor = hottest/most constraining local vnode

    if plan = PlanHotSplit(donor); plan works:
        return HOT_ADD(plan)

    if plan = PlanRegionalAdd(region); plan works:
        return REGIONAL_ADD(plan)

    if atomic zone is limiting:
        return ATOMIC_OVERLOAD

    return NOOP
```

---

## P. Stable state reconciliation

Après réception d'un nouveau topology delta :

```text
for zone touched by changed routing:
    target = topology.Owner(zone)
    holder = authority.Current(zone)

    if target != holder:
        enqueue authority reconciliation(target, holder, zone)
```

La convergence de topology peut donc créer du travail de handoff, mais jamais un second write leader.
