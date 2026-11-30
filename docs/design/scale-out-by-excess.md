# Scale-out: machines give their excess

**Status: a diagnosis of the AWS run of 2026-11-30 and a model. Nothing of
the rule below is implemented.** Code: `ops/experiment/sizing/scale_out.py`.
Run: `aws-rem85-final-1130-132532` (2 machines at the start, 40 allowed, the
load doubles every 90 s from 2 000 to 64 000 writes/s).

## What the run shows

The guard stopped the ramp after the 16 000 plateau, at an order of 23 111
writes/s. The machines were not short:

| At the stop | |
| --- | --- |
| Machines started | 17 of 40 |
| CPU of the machines | median 27 %, hottest 100 % |
| Machines that could receive a vnode | 0 to 2 |
| Vnodes still joining | 19 to 26 of 52 to 57 |
| Distinct vnodes waiting for a receiver, per 30 s | 6 at the start, 37 at the end |
| Vnodes placed, per 30 s | 2 to 7, from the first minute to the last |

The demand for receivers grew with the load. The supply stayed flat. Three
gates each let through a constant rate:

1. **One machine boots at a time.** The reserve asked for 8 to 12 receiver
   offers; the boot credit was 1 in every decision of the log. The forecast
   under test sizes the fleet by its mean CPU, and the mean was low. A
   machine arrived every 22 s.
2. **A machine receives one join at a time, two when it is cold, until the
   join ends.** About half of the joins ended in under 40 s. Fourteen lasted
   470 to 910 s, and kept their machine closed: at 315 s, 12 machines of 15
   answered "vnode still joining", and 10 of the 15 had a CPU under 30 %.
3. **A machine gives through one transfer at a time** (`HOST-COPY-1`, one slot
   for four cores), and a hot handoff moves about 400 zones a second: lots
   sized for a 40 ms pause, four commits each. One vnode received its cell at
   320 items a second for 80 s, then nothing for three minutes. The transfer
   also slows down when its machine is hot.

So the vnodes that waited were not waiting for machines. They waited for
transfers that the hottest machines were the slowest to run.

## The model

`scale_out.py` steps one second at a time: uniform writes, a vnode serves its
share, a split moves half of a vnode's share as fast as its zones are
transferred. It takes from the run the ramp, the boot delay, the admission
rule of a receiver, one transfer out per machine and the rate of a lot
transfer. Two values are fitted: the CPU of a write (0.7 ms) and the least
time a seat stays taken (40 s).

| | Run | Model |
| --- | ---: | ---: |
| Stop | about 340 s | 352 s |
| Last plateau held | 16 000 | 16 000 |
| Machines at 315 s, at the stop | 15, 17 | 15, 17 |
| Sources waiting, at most | 37 | 29 |
| Vnodes joining, at most | 26 | 28 |
| Median CPU at 315 s | 27 % | 24 % |
| Receiver offers at 315 s | 0 | 0 |
| Vnodes at the stop | 57 | 76 |

The model has a third more vnodes than the run. It has no network, no memory
and no disk.

## What each change gives

All on the same ramp. "Waiting" is the most sources without a receiver at
one time.

| Policy | Last plateau held | Machines | Vnodes | Waiting |
| --- | ---: | ---: | ---: | ---: |
| As the run | 16 000 | 17 | 76 | 29 |
| One boot per waiting source machine | 16 000 | 40 | 282 | 140 |
| Seats by CPU headroom, not one join | 16 000 | 11 | 113 | 15 |
| Transfers by unit, 2 000 zones/s | 64 000 | 23 | 186 | 159 |
| Machines give their excess, lots | 8 000 | 6 | 10 | 2 |
| Machines give their excess, units | 64 000 | 28 | 94 | 18 |

More machines alone do not help: the cap is reached and nothing moves faster.
More seats alone do not help either: more joins queue behind the same single
transfer of their source. **The transfer rate decides.** A fold by unit moved
1 155 to 7 452 zones a second in the same run (median 3 660); the model keeps
64 000 from 1 200 zones a second with the rule of the run and from 1 600 with
the rule below.

With units the rule of the run holds this ramp, and leaves 159 sources
waiting and 186 vnodes: every vnode above 50 writes/s asks and waits its turn.
It also boots at a fixed pace, which this ramp happens to need:

| Load doubles every | Rule of the run, units | Machines give their excess, units |
| --- | --- | --- |
| 90 s | 64 000, 25 machines, 196 vnodes | 64 000, 28 machines, 96 vnodes |
| 60 s | stops at 298 s, 32 000 | 64 000, 31 machines, 68 vnodes |
| 40 s | stops at 163 s, 16 000 | 64 000, 35 machines, 70 vnodes |

## The rule

A request to open a vnode is a list entry: it has an owner, a cooldown, a
patience, and it piles up. The rule replaces it by two numbers each machine
knows about itself.

1. **Excess.** A machine over its CPU target has an excess: what it will
   carry once its transfers are done, less the target. It gives that much:
   as many of its vnodes split, largest first, as the excess needs, each
   through its own transfer. Nothing is remembered from one second to the
   next; a machine that is still over asks again.
2. **Headroom.** A machine under the target offers seats: how many receivers
   its CPU admits, counting what is already on its way to it. A join that
   costs nothing holds no seat.
3. **The hottest first.** A seat goes to the hottest machine it relieves.
4. **Boots follow the load.** Machines to start: what the excess of the
   fleet needs at the target, the growth of the last seconds kept up for the
   time a machine takes to boot, less those ready and booting. Not one at a
   time, and not one per request.
5. **Relief is not paced.** A transfer that empties a hot machine does not
   yield to the writes it is there to remove.

Each part is needed in the model. With one boot at a time the rule holds
16 000; with one seat or one transfer per machine, 32 000; with paced relief,
16 000.

## What stays peer to peer

- A machine computes its excess and its headroom from its own load and the
  transfers it takes part in. No one plans for it.
- The source chooses what it gives and to which address (`PreferNear`), as
  today. The receiver admits, as today.
- Starting a machine is the one act that is not a peer's. It needs a sum:
  the excess of the fleet. The component that calls the cloud adds the
  numbers the machines publish. It does not choose who gives or who
  receives.
- Today the provisioner also matches sources and receivers. The rule lets a
  machine with headroom ask the hottest machine it knows instead: the
  receiver pulls. The model does not distinguish who initiates.

## What it needs, in order

1. **Hot handoffs by unit.** The copy, catch-up, freeze and install of
   UNIT-1, for a vnode that takes writes. A unit carved from a right lets one
   vnode give to several receivers at once. This is the lever; the rest does
   not hold without it.
2. **A seat follows the cost of a join, not its presence.** The agents
   already measure it (median 0.19 core).
3. **Relief ahead of pacing** for a transfer whose source is over its target.
4. **Excess and headroom in the machine facts**, and boots from their sum.
5. Then the vnode's own write limit can stop asking for receivers.

## What the model does not say

- **The pause of writes of a unit under load.** On AWS the cold folds froze
  a unit for 591 ms at the median (see the cold fold note). A hot handoff
  needs the 100 ms goal first.
- **The cost of a transfer while its machine is saturated.** The model
  charges 0.25 core an end and lets relief run at full rate.
- **Skewed writes.** The model is uniform: half the share is half the load.
- **Memory, disk and the network.**
- **The vnode count.** The model overstates it by a third on the run.
