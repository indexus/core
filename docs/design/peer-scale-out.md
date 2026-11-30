# Scale-out between peers (PEER-SCALE)

**Status: a design and a model. Nothing of it is in the core.** Model:
`ops/experiment/sizing/scale_out.py` (`peers`), tests in
`test_scale_out.py` (`PeersTest`). It follows
[scale-out under a doubling load](scale-out-under-a-doubling-load.md), which
describes what the core does today.

## What is not a peer's today

The transfers are between peers: a vnode asks its source, the source gives,
the right changes hands between the two. Deciding who receives and when a
machine starts is not:

| Today | What it costs as the fleet grows |
| --- | --- |
| A vnode asks the provisioner for a receiver | one place every request goes through |
| The provisioner surveys every machine for each request (`facts.sh`) | a survey of N machines per request |
| It admits one launch batch every 2 s (`GlobalAPICooldown`) | a constant rate for the whole fleet |
| It sums the CPU of the fleet to size it (BOOT-1) | a sum only it can make |
| A machine receives one join at a time, gives through one slot for four cores | counts, whatever the size of the machine |
| 30 s of boot lead, 10 s and 30 s windows, 15 s cooldown, 3 min patience | durations fitted on runs at 2 000 to 16 000 writes/s |

In the model the rule of the core follows a load that doubles every 90 s
from 2 000 writes/s up to 256 000, and stops there: 0.5 launch batch a
second is 45 placements per doubling, and the fleet then needs 90 more
machines. Without that pause, and with a survey that costs nothing, the same
rule reaches 16 million writes/s with 7 700 requests waiting. The logic is
not what stops it. The single place is.

## The rule

Every machine runs the same three acts, on what it measures itself and on
what the peers it gossips with told it. `T` is the CPU target of a machine.

**Gossip.** A machine already exchanges membership with one peer per XOR
bucket each round (GOS-1): log2 N peers. It adds two numbers: its load once
its transfers are done, as a fraction of its cores, and the machines it is
starting.

**Steal.** A machine takes half of the largest vnode of the hottest machine
it heard of that is over `T`, unless that would leave the taker over `T`
*and* hotter than the giver. The giver admits takers while it is over `T`,
with what it carries at that moment. It is the join of today, asked by the
machine that has room instead of placed by a third party. Its transfers out
at one time: as many as it takes to give zones as fast as it writes them,
`ceil(writes per second / zones per second of one transfer)`, within its
cores. Its joins in at one time: what its CPU admits at the measured cost of
a join.

**Divide.** A machine over `T` counts the machines the fleet needs for each
of its machines, as it sees it:

```
ahead      = load * (1 + min(1, growth of its writes * time its last start took))
fleet_need = (ahead and the loads it heard, scaled alike) / T
             / (itself + the peers it heard + the machines they start)  - 1
credit     = min(ahead / T - 1 - the machines it starts, fleet_need)
```

Two machines that each hold less than one machine's worth of credit pool it
at the one that holds more, for the time a start takes. Whoever holds a whole
machine's worth, and has been over `T` for one measure window, starts a
machine. The new machine knows its parent and steals from it first.

Starting a machine is the one call that leaves the mesh. Any machine makes
it, for one machine. Nothing in it chooses who gives or who receives.

## Why it does not run away

- A machine at rest does nothing: under `T` it holds no credit, and nobody
  over `T` means nobody to steal from.
- Credit is conserved. A machine holds at most what its own load needs, and
  at most what the peers it heard need together: machines with room, and
  machines on their way, cancel it. Pooling moves credit, it creates none.
- A machine must stay over `T` for a window before it starts anything. A
  burst starts nothing.
- The lead never exceeds a doubling, as in BOOT-1.
- A steal cannot overshoot: the taker ends under `T` or cooler than the
  giver. Two machines cannot hand the same load back and forth.

## What depends on the load: nothing

A machine measures its CPU, the growth of its own writes, how long its last
start took, how fast one of its transfers moves zones, and what a join costs
it. Every quantity in the rule is per machine. The fleet is the same picture
at any size:

| Start | Then | Writes acknowledged, at least | Machines | Hottest machine, at most | All under 55 % at |
| ---: | --- | ---: | ---: | ---: | ---: |
| 5 000 writes/s | at rest | 100 % | ×1.00 | 44 % | |
| 40 000 | at rest | 100 % | ×1.00 | 44 % | |
| 2 560 000 | at rest | 100 % | ×1.00 | 44 % | |
| 25 000 000 | at rest | 100 % | ×1.00 | 44 % | |
| 5 000 | doubles in 45 s | 100 % | ×2.00 | 82 % | 180 s |
| 40 000 | doubles in 45 s | 100 % | ×2.31 | 78 % | 180 s |
| 2 560 000 | doubles in 45 s | 100 % | ×2.47 | 84 % | 180 s |
| 25 000 000 | doubles in 45 s | 100 % | ×2.46 | 86 % | 180 s |

The ramp ends at 90 s. A doubling from 44 % needs 1.75 times the machines at
a target of 50 %. The
fleet takes 2 to 2.5 times: it looked ahead while the load grew, and the
growth stopped. The rule of the core overshoots alike (×2.31 at 40 000).

What remains chosen, and does not depend on the load: the target `T`, the
measure window (10 s in the model), the gossip round (2 s), and the pause a
write may see when a unit changes hands (100 ms).

## The same ramp as the run, and thirteen doublings

The ramp of 2026-11-30 (2 000 to 64 000 writes/s, doubling every 90 s), a
transfer at 3 000 zones a second:

| Policy | Last plateau held | Machines | Vnodes | Waiting, at most |
| --- | ---: | ---: | ---: | ---: |
| As the run | 16 000 | 17 | 76 | 29 |
| The rule of the core | 64 000 | 30 | 64 | 23 |
| Peers, five draws of their gossip partners | 64 000 | 29 to 33 | 79 to 119 | 5 to 8 |

From 2 000 to 16 384 000 writes/s, doubling every 90 s, no cap on machines:

| Policy | Last plateau held | Machines at the end | Waiting, at most | Writes acknowledged, at least |
| --- | ---: | ---: | ---: | ---: |
| The rule of the core, one launch batch every 2 s | 256 000 | stops at 712 s | 104 | |
| The rule of the core, no pause, free survey | 16 384 000 | 7 434 | 7 724 | 98.7 % at the end |
| Peers, 5 000 zones/s a transfer | 16 384 000 | 7 822 | 869 | 99.8 % |
| Peers, 4 000 zones/s | 16 384 000 | 7 842 | 892 | 99.5 % |
| Peers, 3 000 zones/s | 16 384 000 | 8 163 | 1 192 | 96.3 % |

The load needs 5 734 machines at the end; the peers have 1.37 times that,
3.9 vnodes a machine, and at the end of each ramp a median CPU of 72 % with
the hottest machine at 100 %, from 14 machines to 3 917. "Waiting" is the
machines over `T` with nothing on its way out and no machine starting: 20 to
40 % of the fleet at the end of a ramp, at every size.

## What the model says of the transfer rate

Moving load is moving zones. A machine that halves its load gives half its
zones, and what it keeps goes on filling. Under a load that doubles every
`P` seconds a machine holds about `2 * writes * P` zones, and must give half
of them within `P`: it must give zones about as fast as it writes them,
whatever `P` and whatever the size of the fleet. That is why the hottest
machines of 2026-11-30 were the last relieved, and why the rule sets the
transfers out of a machine from its own writes. With one transfer at 3 000
zones a second the thirteen doublings hold with hot spots; from 4 000 they
hold cleanly. A doubling faster than a machine boots (40 s for 32 s of boot
and window) is not followed by any rule here: it needs machines kept ready.

## Where it comes from

Nothing here is new. Taking work from the busiest peer one knows is work
stealing (Blumofe and Leiserson, 1999). Equalising with a neighbour while
there is a gradient is diffusive load balancing (Cybenko, 1989). Estimating
a mean of the fleet from the peers one meets, and moving weight between
peers until someone holds a unit, is gossip aggregation (Kempe, Dobra and
Gehrke, 2003). Splitting a range in two for a new node is what Indexus
already does (JOIN-1).

## What it needs in the core, in order

1. **The two numbers in the membership exchange**: the load of the host and
   the machines it is starting. Read-only: nothing acts on them yet.
2. **Steal**: a host with room starts a vnode that joins near the largest
   vnode of the hottest host it heard of. The source already refuses a
   spawned vnode it no longer needs (`ErrNotNeeded`); it would refuse on the
   rule above. `Place` and the request to the provisioner go.
3. **Transfers out from the writes of the host**, in place of one slot for
   four cores, and joins in from the measured cost of a join.
4. **Divide**: the credit, its pooling in the exchange, and the call that
   starts one machine. The cap of an operator is then a budget each call
   checks, not a decision.
5. **A host acts as one peer.** Today a host is several vnode processes and
   an agent that belongs to the experiment. Which of them holds the load of
   the host and makes these calls is to decide first.

Each step can run beside the provisioner and be compared with it.

## What is not known

- **Everything measured.** This is a model fitted on one run. It has no
  network, no memory, no disk, uniform writes, and one size of machine.
- **The contraction.** The model only grows. A cold fold is already decided
  between two peers; the symmetric rule (a machine far under `T` gives
  everything to peers with room and stops) is not written.
- **The gossip partners.** The model draws log2 N peers at random each round.
  The real exchange follows XOR buckets, which is not a uniform draw.
- **Credit under loss.** A lost answer can count a credit twice, for the time
  a start takes at most. The model loses no message.
- **A skewed load.** Half a vnode is half its load only when writes are
  uniform.
- **The pause of writes and the rate of a unit under load on AWS**, as in the
  note this one follows.
