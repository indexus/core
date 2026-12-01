# Scale-out under a load that doubles

**Status: implemented on 2026-11-30 after the AWS run of that day, tested
locally and modelled. No AWS run has used it.** Code:
`internal/mesh/unit.go` (a join by units), `internal/autoscale/autoscale.go`
(SCALE-2), `internal/autoscale/reserve.go` and
`internal/adapter/provisioner/placement.go` (BOOT-1),
`ops/experiment/sizing/scale_out.py` (the model). Run:
`aws-rem85-final-1130-132532` (2 machines at the start, 40 allowed, the load
doubles every 90 s from 2 000 to 64 000 writes/s).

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

The demand for receivers grew with the load and the supply stayed flat:

1. **A join moved about 400 zones a second**: lots sized for a 40 ms pause,
   four commits each, and slower still on a hot machine, where a transfer
   yields to the writes. One vnode received its cell at 320 items a second
   for 80 s, then nothing for three minutes. Fourteen joins lasted 470 to
   910 s.
2. **A machine receives one join at a time, two when it is cold, until the
   join ends.** With joins that long, 12 machines of 15 answered "vnode
   still joining" at 315 s, and 10 of the 15 had a CPU under 30 %.
3. **Every vnode over 50 writes a second asked for a receiver**
   (`SCALING_WRITES=50`): at 16 000 writes/s that is 320 vnodes wanted,
   whatever the machines could carry. The requests could only pile up.
4. **One machine booted at a time**, every 22 s, whatever the load.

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
and no disk. Near the rate where a policy starts to hold, its answer changes
with small changes of the parameters: read the tables as an order, not as a
forecast.

## What changed in the core

1. **A join receives its cell unit by unit (UNIT-1).** The source gives the
   part asked for as a fold does: each unit copied while it is written,
   frozen, installed in one commit, the copy of the next unit overlapping
   the cutover of the current one. In process (32 writers, 1 ms round trip,
   4 096 zones): 2 000 zones a second against 373 by lots. The p99 of a
   write during the join is 106 ms against 45 ms: the price of a unit that
   changes hands whole, around its goal of 100 ms.
2. **The copies of a join do not yield to the writes of a busy host.** They
   are what takes those writes away. A fold still yields.
3. **A write limit asks only on a machine over its CPU target (SCALE-2).**
   Under the target the machine serves those writes. The limit says which
   vnode is worth splitting, the CPU when.
4. **The machines started follow the load (BOOT-1).** The provisioner sizes
   the fleet from the cores in use for ten seconds at least, and their
   growth over the 40 s that follow: those ten seconds and the 30 s a
   machine takes to carry load. It never plans beyond a doubling, and a
   burst of one survey starts nothing. A request that finds no receiver in a
   fleet with CPU to spare starts one machine at most.

Unchanged: one join at a time per machine, two when it is cold; one transfer
out of a machine of four cores (HOST-COPY-1); one scale-up in flight per
vnode (SCALE-1), its cooldown and its patience; a spawned vnode that is no
longer needed leaves before it receives anything.

## What the model says of it

"Waiting" is the most sources without a receiver at one time. The load
doubles every 90 s.

| Policy | Last plateau held | Machines | Vnodes | Waiting |
| --- | ---: | ---: | ---: | ---: |
| As the run | 16 000 | 17 | 76 | 29 |
| One boot per waiting source machine | 16 000 | 40 | 282 | 140 |
| Seats by CPU headroom, not one join | 16 000 | 11 | 113 | 15 |
| Transfers by unit alone, 3 000 zones/s | 64 000 | 23 | 195 | 171 |
| The rule, lots | 8 000 | 5 | 10 | 4 |
| The rule, units at 2 000 zones/s | 16 000 | 12 | 24 | 6 |
| The rule, units at 3 000 zones/s | 64 000 | 30 | 64 | 23 |

More machines alone do not help: the cap is reached and nothing moves faster.
More seats alone do not help either: once joins are short, the seats of the
run are enough, and more of them only make more vnodes. **The transfer rate
decides**, and the rule decides how many requests and vnodes it takes. With
one transfer out of a machine the rule holds 64 000 from 2 500 zones a
second; with two, from 2 000.

The next table runs each policy to 60 s after its last ramp, 100 s further
than the one above:

| Load doubles every | Units alone, 3 000 zones/s | The rule, 3 000 zones/s | The rule, two transfers out |
| --- | --- | --- | --- |
| 90 s | 64 000, 28 machines, 237 vnodes, 200 waiting | 64 000, 30 machines, 66 vnodes, 23 waiting | 64 000, 30 machines, 66 vnodes |
| 60 s | stops at 301 s, 32 000 | stops at 308 s, 32 000 | 64 000, 33 machines, 65 vnodes |
| 40 s | stops at 166 s, 16 000 | stops at 160 s, 16 000 | 64 000, 38 machines, 68 vnodes |

Each part is needed at 3 000 zones a second and a doubling in 90 s: with
every vnode over its limit asking, the rule holds 8 000; with one boot at a
time, 32 000; with paced joins, 16 000.

## What stays peer to peer

- A vnode decides to ask from its own writes and the CPU of its own machine.
  No one plans for it.
- The joining vnode asks its source for the part of a right inside its cell.
  The source chooses its units, the receiver admits them, and the right
  changes hands between the two.
- Starting a machine is the one act that is not a peer's. It needs a sum:
  the CPU of the fleet. The component that calls the cloud adds the numbers
  the machines publish. It does not choose who gives or who receives more
  than before: `Place` and its admission are unchanged.

## What the runs of the evening add

The model now draws who asks again first, as the provisioner serves: a seat
goes to the vnode that asks in the second it frees, and the founder of
`aws-rem85-simple16k-1130-214914` waited 93 s for its first. With units and
first-come seats the rule above holds 64 000 in four draws of six. Given to
the hottest vnode, in six of six. **Without units it does worse than the
runs** (8 000): asking only on a hot machine makes fewer joins, and by lots
each is as slow. SCALE-2 is not to be used without units. The detail is in
[scale-out between peers](peer-scale-out.md).

## What does not scale

The rules above still go through one provisioner, which surveys every
machine for each request and admits one launch batch every 2 s. In the model
that stops the same ramp at 256 000 writes/s. The design that has no such
place is [scale-out between peers](peer-scale-out.md).

## What is not known

- **The rate of a join by units on AWS, under load.** 2 000 zones a second
  were measured in process, with several records a zone; folds by units moved
  1 155 to 7 452 zones a second on AWS (median 3 660), with no load. The
  model holds 16 000 at 2 000 and 64 000 from 2 500.
- **The pause of writes.** A unit freezes for the time of its seal and its
  install. In process the p99 of a write during a join is 106 to 126 ms and
  the longest pause of a run 129 to 625 ms. On AWS the cold folds froze a
  unit for 591 ms at the median when the budget started at 1 MiB; it starts
  at 256 KiB since.
- **An unpaced join on a saturated machine.** It takes CPU from the writes
  it is there to remove. One transfer out of a machine bounds it.
- **A second transfer out of a machine.** The model needs it when the load
  doubles in 60 s or less, or when a join moves under 2 500 zones a second.
  It is not enabled. `limits.copy_slots` alone would not do: a cold machine
  takes a second join only on a host with one slot, and the model loses
  more from that second seat than it gains from the second transfer. Both
  should move together, after the rate is measured.
- **The lead and the 50 % target of BOOT-1**, and a load that is not
  uniform: the model splits a vnode's load in half with its addresses.
- **The lots.** A move of a vnode to another disk still uses them, and
  `Service.LotJoins` keeps their tests on a join. They can go once a move
  gives units too.
