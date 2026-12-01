# Elasticity from first principles

Status: proposal, validated in simulation only (2026-12-01). Model:
`ops/experiment/sizing/elastic.py`; claims under test in
`ops/experiment/sizing/test_elastic.py`; every table below comes from
`python3 ops/experiment/sizing/elastic.py campaign` (5 seeds per row, about 6 minutes).

This note starts again from what scale-out has to do, rather than from the
mechanisms already in the code. It replaces neither `peer-scale-out.md` nor
`scale-out-under-a-doubling-load.md`; it says which of their parts survive.

## 1. What the AWS runs of 2026-11-30 measured

From 25 000 per-vnode samples of aws-rem85-final-1130-132532 and
aws-rem85-simple16k-1130-214914 (4-core machines, two vnodes each, the bench
doubling every 90 s: a 45 s plateau, then a 45 s ramp):

| quantity | measured |
|---|---|
| CPU of one write at load | 0.43 to 0.74 ms (median by rate band); 0.6 ms used |
| writer time of one write | 0.3 to 0.5 ms at load: one writer serves about 2 500 writes/s |
| CPU of a transfer out | about +0.5 core on the donor |
| CPU of a joining receiver | 0.1 core at the median, 0.45 at p90 |
| launch to a usable machine | 20 to 21 s |
| fold rate, unloaded | 3 660 zones/s (median) |
| relief of the founders during the runs | about 250 zones/s, host at 96 to 100 % CPU |
| joining span of a new vnode | p50 52 s and 156 s, p90 668 s and 406 s |
| breakdown | 276 s (16 000 writes/s plateau) and about 330 s (ramp to 32 000) |

The earlier model (`scale_out.py`) said the rule with units would hold. The runs
did not, because three things it left out are exactly what happens on a hot
machine:

1. **Processor sharing.** When a machine asks more CPU than it has, its writes
   *and its copies* get a fraction of what they asked. A hot donor copies slowly
   exactly when it most needs to give.
2. **A transfer moves items, not a share.** Its length grows with the data the
   range holds, and the data grows while the range waits.
3. **Pacing of hot donors** (main slows copies out of a machine above its
   threshold) turns (1) into a stall.

`elastic.py` models these three, plus a client backlog (refused writes wait and
come back to the same keys), reads forwarded for items not copied yet, the
receiver's CPU, and the boot. With the constants above and main's rules it
breaks at 262 s on every seed (the runs: 276 s and about 330 s):

| main, bench90 to 32 000 | held | worst backlog (s) | first breakdown (s) |
|---|---|---|---|
| as the runs used it | 0/5 | 113.1 | 262 |
| without pacing hot donors | 0/5 | 26.5 | 350 |
| without the 2 s pause between placements | 0/5 | 113.1 | 262 |
| neither | 0/5 | 26.5 | 350 |
| neither, and writes move before the data | 5/5 | 0.2 | - |

The 2 s placement pause does not matter at this scale; pacing hot donors is
the first cause; moving the data before the writes is the one that cannot be
tuned away (section 3).

## 2. The principles

These are the requirements as stated, each turned into something checkable.

| principle | what it means here |
|---|---|
| relieve a node as fast as possible | the time from "I am too hot" to "my write rate dropped" is what counts, not the time to finish a copy |
| writes start at once on the receiver | the receiver owns the writes of a range before it holds its items |
| a machine as fast as possible when none is free | the boot is the floor of the lead time; nothing else may add to it in series |
| one transfer rather than several | one copy lane out and one in per machine; more lanes cost CPU and move more |
| ranges neither too big nor too small | a range is cut to the share a donor must give; no fixed range size |
| peer to peer | every decision uses the machine's own measures and what log2 N gossip partners said, a few seconds old |
| anticipate on resources | a machine sheds on its projected CPU (writes, reads, copies) over the lead time, before saturation |
| anticipate the network | the copy rate is a measured constant per lane; a lane never exceeds it; copies count in the load |
| slow the writers in critical cases | admission control: refuse writes beyond capacity, the clients retry (HTTP 429 / S3's 503 Slow Down) |
| not adversarial | uniform writes; a strong but short growth |

## 3. Three bounds that do not depend on the implementation

**Lead time.** A machine sheds above `HIGH` of its CPU and must have a receiver
ready within the lead time `L` (boot, a gossip round, the setup of a transfer).
During `L` a load doubling every `T` seconds grows by `2^(L/T)`. The machine
saturates unless `HIGH · 2^(L/T) < 1`, that is

    T > L · ln 2 / ln(1 / HIGH)          (HIGH = 0.7: T > 1.94 L)

With a 20 s boot, `L` is about 25 to 30 s, so a smooth doubling every 50 to
60 s is the limit. The simulation agrees: a doubling every 60 s holds on every
seed up to 1 000 000 writes/s, every 30 s fails on every seed. A 60 s boot
holds a doubling every 180 s; a 100 s boot does not (section 6). The bench's
45 s ramp is a doubling in 45 s, compensated by the 45 s plateau after it.

**Data.** With inserts, the data a machine holds grows as its writes:
after exponential growth, the fleet holds about `W·T / ln 2` items. Each
doubling must hand half of it to the new machines within `T`, so the copies must
run at about `W / (2 ln 2) ≈ 0.72 W` items/s: per donor, 0.72 of its own write
rate, *whatever the doubling period*. A machine at its target writes about
3 700 items/s; one lane copies 3 000 unloaded. The copy is at its limit on an
idle donor and well below it on a hot one. **Relief cannot wait for the data.**

**Pre-copy convergence.** A copy then cut-over (UNIT-1 with catch-up, live
migration by pre-copy as in Clark et al. 2005) ends only if the copy outruns the
writes into the range: `f · R_copy > w_range`, with `f` the share of CPU the copy
gets. On a hot donor `f` falls exactly when `w_range` rises. In the model the
pre-copy transfers of hot ranges hit the 300 s cut-off and freeze writes; no
seed holds.

## 4. The rule

One rule per machine, run every gossip round (2 s):

1. **Measure.** `u` = projected CPU: writes and reads of the ranges it owns or
   has been promised, times the growth it sees over the lead time, plus the CPU
   of the copies it runs. Growth is measured on the write rate per unit of
   address space, so a machine that just gave or received does not mistake that
   for growth.
2. **Shed.** If `u > HIGH` (0.7), take the coolest of `log2 N + 2` gossip
   partners whose `u` is below `TARGET` (0.6); give it the share
   `min(u - TARGET, TARGET - u_peer)` of its writes. Ranges are cut to that share
   (a cut is metadata); among its ranges, prefer those with the fewest items per
   unit of address.
3. **Writes first.** The receiver installs the ranges and takes their writes
   after the setup (about 1 s). Items follow on one copy lane, oldest transfer
   first; reads of items not yet copied are forwarded to the donor (the dual mode
   of Zephyr, the reactive pull of Squall).
4. **Relay.** A machine may pass on a range it is still receiving: the rest of
   that range's copy is redirected to the next receiver.
5. **Boot.** If no partner has room, the machine adds its excess `u - TARGET` to
   the sum carried by gossip; the fleet launches `ceil(sum / TARGET)` machines
   minus those already on their way or still empty. A new machine counts as
   empty for everyone as soon as it is launched, so offers can target it during
   its boot.
6. **Admission.** A machine never accepts more writes than its CPU allows after
   its copies; the rest is refused and retried by the client.

## 5. What the simulation says

### Mechanisms (bench, doubling every 90 s)

| policy | held | worst backlog (s) | machines / needed | items moved / written | transfer p90 (s) | peak items owed / written |
|---|---|---|---|---|---|---|
| main, to 64 000 | 0/5 | 167.0 | 1.42 | 0.00 | - | - |
| peers, copy then cut over, to 64 000 | 0/5 | 157.5 | 1.74 | 0.49 | 301 | - |
| peers, writes first, no relay, to 1 000 000 | 0/5 | 23.8 | 2.40 | 0.32 | 202 | 0.59 |
| peers, writes first, 2 lanes, to 1 000 000 | 5/5 | 0.9 | 1.50 | 0.75 | 57 | 0.35 |
| peers, writes first, no projection, to 1 000 000 | 5/5 | 1.0 | 1.21 | 0.28 | 149 | 0.34 |
| peers, writes first, no admission, to 1 000 000 | 5/5 | 0.3 | 1.23 | 0.29 | 135 | 0.47 |
| **the rule, to 1 000 000** | **5/5** | **0.5** | **1.23** | **0.29** | **137** | **0.46** |
| the rule, to 16 000 | 5/5 | 0.0 | 1.40 | 0.31 | 107 | 0.39 |
| the rule, to 10 000 000 | 5/5 | 1.6 | 1.36 | 0.44 | 75 | 0.70 |

"Needed" counts machines at 60 % CPU for writes alone; copies and reads take
the 23 to 36 % above it. Writes first and relay are both necessary. A second
lane holds as well but moves 2.6 times the data and needs 22 % more machines.

### Granularity (the rule, to 1 000 000)

| variant | held | worst backlog (s) | peak items owed / written |
|---|---|---|---|
| 1 range per machine at the start, cut to fit | 5/5 | 0.5 | 0.45 |
| 64 ranges per machine, cut to fit | 5/5 | 0.5 | 0.50 |
| 4 fixed ranges per machine | 0/5 | 167.6 | 0.78 |
| 64 fixed ranges per machine | 0/5 | 15.4 | 0.83 |
| narrowest range 1/256 of the space | 0/5 | 2.6 | 0.60 |
| narrowest range 1/65 536 | 5/5 | 0.5 | 0.45 |
| at most 100 000 items per transfer | 5/5 | 0.3 | 0.49 |
| at most 10 000 000 items per transfer | 5/5 | 0.5 | 0.46 |
| 1 vnode (writer) per machine | 0/5 | 58.5 | 0.46 |
| 2 vnodes per machine | 5/5 | 0.7 | 0.48 |

What matters is not how many ranges or vnodes exist but whether a donor can give
exactly the share it must: fixed ranges fail at every count, cut ranges hold at
every count. The narrowest range must be well below `1 / machines` (1/256 fails
at about 350 machines). Once writes move first, the size of a transfer no longer
decides the relief, so a cap on items per transfer changes little. A machine
needs enough serial writers to use its cores: one writer (about 2 500 writes/s)
cannot use 4 cores (about 6 000).

### Growth profiles (the rule)

| profile | to 64 000 | to 1 000 000 |
|---|---|---|
| doubling every 30 s | 0/5 (backlog 3.9 s) | 0/5 (8.9 s) |
| doubling every 60 s | 5/5 | 5/5 |
| bench, every 60 s (30 s ramps) | 5/5 | - |
| bench, every 90 s (45 s ramps) | 5/5 | 5/5 |
| doubling every 180 s, 300 s | 5/5 | 5/5 |
| linear, 2 000 to the top in 600 s or 1 800 s | 5/5 | 0/5 at 1 800 s, 4/5 at 3 600 s |

A linear ramp from 2 000 to 1 000 000 in 30 minutes adds 550 writes/s every
second: from 2 000 that is a factor 8 in the first 30 s, the steepest relative
growth of all profiles. What a fleet must follow is the relative growth
`d ln W / dt` over the lead time, not the absolute one.

### Sensitivity (the rule, to 64 000)

| variant | held | worst backlog (s) |
|---|---|---|
| copy 1 000 items/s per lane | 5/5 | 0.2 |
| copy 6 000 items/s per lane | 5/5 | 0.1 |
| copy then cut over, copy 6 000 items/s | 5/5 | 0.8 (1.68 machines / needed) |
| boot 60 s, bench90 / doubling every 180 s | 0/5 / 5/5 | 7.5 / 0.8 |
| boot 100 s, doubling every 180 s | 0/5 | 9.1 |
| 0.4 or 0.9 ms of CPU per write | 5/5 | 0.7 / 0.2 |

With writes first the copy rate hardly matters. Copy then cut over would need a
copy twice as fast as measured, and more machines.

### Backpressure

| doubling every 30 s, to 64 000 | held | worst backlog (s) |
|---|---|---|
| no admission | 1/5 | 2.5 |
| admission, copies keep their CPU | 0/5 | 3.9 |
| admission, copies take the slack | 0/5 | 3.2 |

Backpressure does not make a doubling faster than the bound of section 3 hold:
no rule creates machines faster than they boot. What it does is outside this
model: it keeps server queues bounded (the runs had write queues of 3 000 s)
and tells the clients explicitly to slow down, as S3 does with 503 Slow Down
while it repartitions. It is a safety valve, not a scaling mechanism.

### Anticipation

Shedding at 0.6, 0.7 or 0.8 all hold to 1 000 000 (worst backlog 0.3, 0.5 and
0.6 s; 1.31, 1.23 and 1.16 machines per needed). Projecting the growth over the
lead time helps most when the doubling nears its bound (doubling every 60 s:
0.3 s against 0.5 s without). Balancing to a cooler peer before the threshold
(pairwise, as Karger and Ruhl, with a gap of 0.25) changes nothing under uniform
writes; it is kept for skew, which this campaign did not test.

## 6. Is the bench too aggressive?

Yes, compared with the growth measured in production systems and with what
managed stores promise.

- Bodík et al. (SoCC 2010) characterised five real spikes: the steepest rises
  of aggregate load were 0.09, 2.9, 7.0, 8.7 and 25.4 % per minute, reaching 1.05
  to 4.97 times the start over 40 to 130 minutes; the steepest case they cite,
  Twitter during the 2009 inauguration, is about 140 % per minute and about 5
  times in all. The bench doubles every 90 s, 59 % per minute on average and
  a full doubling within each 45 s ramp, and keeps doing so for 5 to 9
  doublings (32 to 500 times).
- The SCADS Director (Trushkowsky et al., FAST 2011), built for spikes, was
  tested with an aggregate load that doubled linearly over five minutes, from a
  CNN.com spike described as ten times in 15 minutes.
- DynamoDB on-demand accommodates up to twice the previous peak at once and may
  throttle beyond it within 30 minutes; AWS recommends spreading growth beyond
  that over at least 30 minutes. S3 answers 503 Slow Down while it scales a
  prefix.
- EC2 boot times: Mao and Humphrey (2012) measured about 97 s for Linux; the
  runs measured 20 to 21 s with a prepared image. The bound of section 3 scales
  with it.

A doubling every 90 s sustained to 32 times is a stress test well beyond the
published spikes; keeping it is useful as long as its result is read with the
bound of section 3 in mind. Profiles to run as well: doubling every 180 s and
300 s, the SCADS spike (twice in 5 minutes, linear), and Bodík's model.

## 7. What changes in the protocol, and what is not known

**Writes before data** is a protocol change, not a tuning. Today a range's right
moves at the end of its copy (lots: per grain; UNIT-1: per unit after freeze and
seal). The rule needs the right to move first, with:

- a dual phase in which the receiver owns writes and the donor still holds the
  older items; reads and conditional writes of an item not yet copied must pull
  it from the donor first (Zephyr's dual mode, Squall's reactive pull);
- the donor keeping the old items, and the durability it had for them, until the
  copy ends: a donor failure in this phase is no worse than before the transfer;
  a receiver failure loses only writes made after the handoff, like any owner;
- the invariants and the verification of `docs/protocol/` extended to that phase
  before any code.

**Copy debt.** At the peak, 34 to 70 % of the items written are still owed to
their owner. Reads of those items are forwarded (the model charges 0.3 ms per
read on the donor). The debt drains on plateaus at one lane per donor. Its cost
on reads and on recovery has to be measured.

**Not in the model:** network bandwidth and disk (copy rate is a measured
constant), skewed writes or hot keys, failures during transfers, memory, the
cost of very many small ranges (metadata, routing), compaction. The model is
fluid: rates, not requests.

## 8. Next steps

1. Write the dual phase (writes first, items after, reads pulled) into
   `docs/protocol/invariants.md` and its verification; check it with the
   existing model checker before code.
2. In the core: rights first for a unit; one copy lane; relay of a unit still
   being received; no pacing of hot donors; load = CPU of writes, reads and
   copies over the lead time.
3. In the harness: the peer rule of section 4 (most of PEER-SCALE is reused:
   gossip, pooled boots, seats to the hottest).
4. AWS: the bench doubling every 90 s and every 180 s, to 64 000. Not launched
   without agreement.

## References

- P. Bodík, A. Fox, M. J. Franklin, M. I. Jordan, D. A. Patterson. Characterizing, Modeling, and Generating Workload Spikes for Stateful Services. SoCC 2010.
- B. Trushkowsky, P. Bodík, A. Fox, M. J. Franklin, M. I. Jordan, D. A. Patterson. The SCADS Director: Scaling a Distributed Storage System Under Stringent Performance Requirements. FAST 2011.
- C. Clark et al. Live Migration of Virtual Machines. NSDI 2005.
- A. J. Elmore, S. Das, D. Agrawal, A. El Abbadi. Zephyr: Live Migration in Shared Nothing Databases for Elastic Cloud Platforms. SIGMOD 2011.
- A. J. Elmore et al. Squall: Fine-Grained Live Reconfiguration for Partitioned Main Memory Databases. SIGMOD 2015.
- S. Barker, Y. Chi, H. J. Moon, H. Hacıgümüş, P. Shenoy. "Cut Me Some Slack": Latency-Aware Live Migration for Databases. EDBT 2012.
- D. R. Karger, M. Ruhl. Simple Efficient Load Balancing Algorithms for Peer-to-Peer Systems. SPAA 2004.
- P. Ganesan, M. Bawa, H. Garcia-Molina. Online Balancing of Range-Partitioned Data with Applications to Peer-to-Peer Systems. VLDB 2004.
- B. Godfrey, K. Lakshminarayanan, S. Surana, R. Karp, I. Stoica. Load Balancing in Dynamic Structured P2P Systems. INFOCOM 2004.
- J. Kuhlenkamp, M. Klems, O. Röss. Benchmarking Scalability and Elasticity of Distributed Database Systems. PVLDB 7(12), 2014.
- M. Mao, M. Humphrey. A Performance Study on the VM Startup Time in the Cloud. IEEE CLOUD 2012.
- Amazon DynamoDB developer guide: on-demand capacity mode, peak traffic. Amazon S3 user guide: optimizing performance (503 Slow Down).
- CockroachDB documentation: load-based splitting; range size 512 MiB.
