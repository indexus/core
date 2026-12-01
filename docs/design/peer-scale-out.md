# Scale-out between peers (PEER-SCALE)

**Status: implemented in the experiment harness behind `PEER_SCALE`, tested
locally, modelled. No AWS run has used it. The node itself does not know
it.** Rule: `internal/peerscale`. Wiring: `ops/experiment/cmd/experiment/
agent_peer.go`, `ops/experiment/elastic/peers.sh` and `boot.sh`. Model:
`ops/experiment/sizing/scale_out.py` (`peers`), tests in `test_scale_out.py`.
It follows [scale-out under a doubling load](scale-out-under-a-doubling-load.md),
which describes the core with its provisioner. Its model left out the
contention of a hot donor; [elasticity from first principles](elasticity-from-first-principles.md)
adds it and keeps the gossip and the pooled boots, but not the transfer:
writes must move before the items.

## What is not a peer's today

The transfers are between peers: a vnode asks its source, the source gives,
the right changes hands between the two. Deciding who receives and when a
machine starts is not:

| Today | What it costs |
| --- | --- |
| A vnode asks the provisioner for a receiver | one place every request goes through |
| The provisioner surveys every machine for each request (`facts.sh`) | a survey of N machines per request |
| It admits one launch batch every 2 s (`GlobalAPICooldown`) | a constant rate for the whole fleet |
| A seat goes to the vnode that asks again first | the hottest vnode waits its turn |
| It sums the CPU of the fleet to size it (BOOT-1) | a sum only it can make |

## What the runs of 2026-11-30 add

Codex compared `aws-rem85-final-1130-132532` (`605b0ecb`) with
`aws-rem85-simple16k-1130-214914` (`2b06e92d`), which broke down on the
16 000 plateau with a write p99 of 2.1 s. Both start with two machines and
the same four founders. Read from their logs:

| | Reference | Breakdown |
| --- | ---: | ---: |
| First receiver of the founder `0q7v`, after its first ask | 55 s | 93 s |
| Its share of the address space at 100 s, 200 s, 272 s | 0.16, 0.094, 0.093 | 0.24, 0.19, 0.19 |
| Its writes per second at 272 s | 1 496 | 2 949 |
| Its items at 272 s | 141 465 | 292 365 |

The four founders asked within 2 s of each other and got their first seat
22 to 93 s later in either run: who got a seat was whoever asked again in
the second a seat freed. The founder `0q7v` asked every 14 to 15 s, was
refused `waiting_for_capacity` or `api_cooldown` thirteen times, and watched
seats go to the other founders and to vnodes born a few seconds earlier.
Once placed, it gave about 250 zones a second by lots while it received
500 to 3 000 new ones: its share fell by a quarter in three minutes, and
stopped falling. Its machine was at 84 to 97 % of CPU, where the copies of
lots yield to the writes.

Two things decide, then: **how fast a hot vnode gives**, and **whether the
seat goes to the vnode that needs it most**.

## The rule

Every machine runs the same acts, on what it measures itself and on what
the peers it gossips with told it. `T` is the CPU target of a machine.

**Gossip.** Every two seconds a machine exchanges with one peer per XOR
distance it knows peers at, at most eight per distance: O(log N) peers. It
sends its load once its transfers are done, as a percent of its cores, the
machines it is starting, the credit it holds when less than one machine, and
the peers it heard last, so that a newcomer is named within a round.

**Give.** A vnode of a machine over `T` that asks for a receiver asks its
own machine. The machine offers half of it to the coolest machines it heard
of, three at most, each told the giver's address and load and the half. A
taker admits unless that would leave it over `T` *and* hotter than the giver,
with what it carries at that moment, what is on its way included. And **a
taker keeps its seat for the hottest machine it heard of over `T`**, for one
window at most: the seat goes to the machine that needs it most, not to the
one that asks first. The new vnode joins near the vnode that asked, and
receives its cell unit by unit (UNIT-1), unpaced.

**Divide.** A machine over `T` counts the machines the fleet needs for each
of its machines, as it sees it:

```
ahead      = load * (1 + min(1, growth of its writes over a window * lead))
lead       = its own boot + a window + the last join it received
fleet_need = (ahead and the loads it heard, scaled alike) / T
             / (itself + the peers it heard + the machines they start)  - 1
credit     = min(ahead / T - 1 - the machines it starts, fleet_need)
             - credit handed to peers + credit received from peers
```

A machine that knows peers and has heard none holds no credit. Two machines
that each hold less than one machine's worth pool it at the one that holds
more, for the time a start takes. Whoever holds a whole machine's worth, and
has been over `T` for one window, starts a machine; the pooled credit is
spent first. Starting a machine is the one call that leaves the mesh. Any
machine makes it, for one machine, within the cap of the run.

## Why it does not run away

- A machine at rest does nothing: under `T` it offers nothing and holds no
  credit.
- Credit is conserved. A machine holds at most what its own load needs, and
  at most what the peers it heard need together: machines with room, and
  machines on their way, cancel it. Pooling moves credit, it creates none.
- A machine must stay over `T` for a window before it starts anything. A
  burst starts nothing.
- The lead never exceeds a doubling, as in BOOT-1.
- A half given cannot overshoot: the taker ends under `T` or cooler than the
  giver. Two machines cannot hand the same load back and forth.
- A seat kept for a hotter machine is kept one window at most.

## What the model says

The model now draws who asks again first: a waiting vnode asks every 15 s,
as the founders did, and a seat goes to whoever asks in the second it
frees. Each draw is a run. Six draws of the ramp of REM-85 (doubling every
90 s), the cap at 40 machines, units at 3 000 zones a second unless said:

| Policy | Draws that held 64 000 | Least held | Machines | Vnodes | Waiting, at most |
| --- | ---: | ---: | ---: | ---: | ---: |
| As the runs, lots | 0 of 6 | 16 000 | 17 to 18 | 58 to 71 | 19 to 28 |
| The core with its provisioner, first come | 4 of 6 | 32 000 | 24 to 30 | 49 to 66 | 20 to 25 |
| The same, seat to the hottest | 6 of 6 | 64 000 | 30 | 61 | 23 |
| Peers | 6 of 6 | 64 000 | 30 to 32 | 60 to 64 | 6 to 9 |
| Peers, units at 2 000 zones/s | 6 of 6 | 64 000 | 29 to 32 | 62 to 90 | 5 to 9 |
| Peers at 2 000, one transfer out of a machine | 0 of 6 | 32 000 | 21 to 25 | 35 to 50 | 3 to 4 |

The runs stopped near 340 s after the 16 000 plateau with 17 machines; the
model stops at 350 to 367 s with 17 to 18. The founder of the model gets its
first seat between 48 and 182 s, depending on the draw.

With lots, nothing holds: asking less only makes fewer joins, each as slow
(the core's rule with lots holds 8 000). With units and first-come seats,
two draws in six lose a doubling. Given to the hottest, every draw holds.
Two transfers out of a machine of four cores give the margin: with them the
peers hold from the 2 000 zones a second measured in process; with one they
need about 3 000.

The fleet is the same picture at any size, the same rule and the same
parameters:

| Start | Then | Writes acknowledged, at least | Machines | Hottest machine, at most | All under 55 % at |
| ---: | --- | ---: | ---: | ---: | ---: |
| 5 000 to 25 000 000 writes/s | at rest | 100 % | ×1.00 | 44 % | |
| 5 000 | doubles in 45 s | 100 % | ×2.00 | 88 % | 135 s |
| 40 000 | doubles in 45 s | 100 % | ×2.56 | 84 % | 135 s |
| 2 560 000 | doubles in 45 s | 100 % | ×2.62 | 97 % | 150 s |
| 25 000 000 | doubles in 45 s | 100 % | ×2.63 | 97 % | 135 s |

The ramp ends at 90 s. A doubling from 44 % needs 1.75 times the machines at
a target of 50 %; the fleet takes 2 to 2.6 times, having looked ahead while
the load grew.

From 2 000 to 16 384 000 writes/s, doubling every 90 s, no cap:

| Policy | Last plateau held | Machines at the end | Writes acknowledged, at least |
| --- | ---: | ---: | ---: |
| The core with its provisioner, one launch batch every 2 s | 64 000 | 39, stops at 541 s | 92 % |
| Peers, transfers out from the writes, 5 000 zones/s | 16 384 000 | 7 772 for 5 734 needed | 99.7 % |
| Peers, the same at 3 000 zones/s | 4 096 000 | 3 174, stops at 1 086 s | 93 % |

What remains chosen, and does not depend on the load: the target `T`, the
measure window (10 s), the gossip round (2 s), and the pause a write may see
when a unit changes hands (100 ms).

## What the model says of the transfer rate

Moving load is moving zones. Under a load that doubles every `P` seconds a
machine holds about `2 * writes * P` zones and must give half of them within
`P`: it must give zones about as fast as it writes them, whatever `P` and
whatever the size of the fleet. That is why the founder of 2026-11-30, giving
250 zones a second by lots while it wrote 1 000 to 3 000, never got lighter.
A unit carries its empty addresses with it: the writes to them go to the
receiver from its install on.

## What the harness does

With `PEER_SCALE=1` (local) or `PEER_SCALE=true` (AWS) the agent of each
machine runs one peer:

- the vnodes of the machine ask their own agent; a founder spawned with the
  provisioner's address asks its agent all the same;
- the agent offers half of the vnode to three takers at most, by their
  `/spawn`, with `giver`, `from` and `half`; the taker admits by the rule
  above; no taker answers 429 with the time of two rounds;
- `peers.sh` names the first peers while a machine knows none; `boot.sh`
  starts one machine: locally `machine.sh`, on AWS one instance of the run's
  launch template, whose client token names a free place of the cap drawn
  at random, so that two machines that draw the same place start one;
- a machine gives through `cores / 2` copy slots, two on a machine of four
  cores; its vnodes join by units (`unit_joins` in its facts), so a cold
  machine admits a second join without a warm lane;
- each machine appends its decisions to its `machines.log`: `gave`,
  `no taker`, `started a machine`, its load, credit and peers.

The provisioner still runs on the first host. Nothing asks it.

## What is not known

- **Everything measured on AWS.** This is a model fitted on two runs. It has
  no network, no memory, no disk, uniform writes, and one size of machine.
  The rate of a join by units under load on AWS is the number that decides.
- **Locally**, the machines are processes on one host of two cores: every
  agent measures the same CPU, so the local run shows that the wiring works
  and loses no write, not how the seats go.
- **The install of a unit**, one commit of its rows, is most of its freeze
  in process (65 to 90 ms). On AWS with EBS it is not measured.
- **The contraction.** The rule only grows. Cold folds are already decided
  between two peers.
- **The gossip partners.** The model draws log2 N peers at random each round;
  the harness asks one per XOR distance, which is not a uniform draw.
- **Credit under loss.** A lost answer can count a credit twice, for the time
  a start takes at most.
- **A skewed load.** Half a vnode is half its load only when writes are
  uniform.

## Where it comes from

Nothing here is new. Giving work to the least loaded peer one knows, and
equalising while there is a gradient, is diffusive load balancing (Cybenko,
1989). Estimating a mean of the fleet from the peers one meets, and moving
weight between peers until someone holds a unit, is gossip aggregation
(Kempe, Dobra and Gehrke, 2003). Copying while writes go on, then sending
again what changed before a short stop, is the pre-copy of live migration
(Clark et al., 2005). Splitting a range in two for a new node is what
Indexus already does (JOIN-1).
