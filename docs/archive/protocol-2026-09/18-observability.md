# 18 — Observabilité et assertions runtime

## Ownership

- `owner_lookup_latency` ;
- `stale_generation_requests` ;
- `forward_hops` ;
- `fresh_lookup_after_forward` ;
- `unexpected_local_read_non_owner` **MUST = 0**.

## Capacity

Par machine :

```text
owned_items
residual_items
staging_items
reserved_incoming_items
available_items
app_write_rate
mirror_write_rate
copy_in/out
```

Assertion :

\[
Owned+Residual+Staging+ReservedIncoming\le C
\]

## Handoff

- snapshot bytes/items ;
- mirror incoming/drain ;
- `rho` ;
- time to converge ;
- freeze duration ;
- parked writes ;
- retry/abort counts ;
- recovery phase ;
- residual GC duration.

## Topology

- active vnodes ;
- anchors / workers ;
- skeleton cells ;
- stable lower bound ;
- fragmentation ratio ;
- hot split count ;
- safe-atom escalations ;
- atomic overloads.

## Balloons

- trials ;
- leases acquired ;
- conflicts parent/child ;
- stale digest rejection ;
- hot preemption ;
- planned vs realized copy ;
- workers removed ;
- machines drained ;
- target invalidation reasons.

## P2P quality

- ResourceOffer probes / successful reservation ;
- offer staleness ;
- regional census message count ;
- summary tree bytes ;
- decisions reading forbidden oracle state (simulation MUST = 0).

## Performance KPIs

\[
MachineEfficiency=M_{LB}/M_{active}
\]

\[
WriteEfficiency=Acked/(M\cdot H)
\]

avec une métrique atom-aware :

\[
Acked/\min(MH,H/p_{max})
\]

\[
VnodeFragmentation=V/K_{stable,LB}
\]

et :

```text
copy amplification = copied bytes / logical bytes relocated
```

## Debugging

Pour chaque topology delta, conserver une trace compacte :

```text
why
input evidence
old membership digest
new membership digest
zones moved
machines involved
reservations
F barriers
forward traces
```

Le protocole est suffisamment déterministe pour permettre un **replay offline** d'une décision à partir de cette trace, ce qui est un avantage opérationnel important.
