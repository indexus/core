# Elasticity from first principles

This is the journal: reasoning, model and runs, in the order they came. What
the code does today, with its settings and defaults, is in `elasticity.md`.

Status: proposal, validated in simulation only (2026-12-01). Model:
`ops/experiment/sizing/elastic.py`; claims under test in
`ops/experiment/sizing/test_elastic.py`; every table below comes from
`python3 ops/experiment/sizing/elastic.py campaign` (5 seeds per row, about 6 minutes).

This note starts again from what scale-out has to do, rather than from the
mechanisms already in the code. The notes on PEER-SCALE (`peer-scale-out.md`,
`scale-out-under-a-doubling-load.md`) live on branch `claude/scale-out-by-excess`;
this one says which of their parts survive.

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

## 9. Levels: keep the reads true, give up locality only when forced

The property to keep: **a read may be slightly stale, but it shows a state the
zone really had.** A receiver must never show a recent item without what the
zone held before it. A single writer per zone holds at every level.

| level | when (measured by the donor, per transfer) | transfer | reads on the receiver |
|---|---|---|---|
| 0 normal | `u < HIGH` and the copy ends before saturation | copy, catch-up, short freeze, cut-over | complete zone |
| 1 pressure | `u > HIGH`, or saturation projected before the copy ends | same, with small units, copies first on the CPU, no pacing | complete zone |
| 2 extreme | CPU at `CRITICAL` (0.95), writes already refused, or the copy cannot converge | the donor freezes the zone, the right moves now, items follow | the donor's frozen image (a state that existed) plus the receiver's writes in order; if the donor cannot answer, the read waits or fails, never returns the partial copy |
| 3 backpressure | level 2 does not relieve: no receiver within the time to saturation | admission: writes beyond capacity are refused and retried | unchanged |

Level 2 keeps the reads true as long as no read is answered from the partial
copy alone. What it gives up is read latency and availability (a read of an
incomplete zone needs its donor), not the chronology.

How often level 2 is needed depends on the copy rate (model, `elastic.py levels`):

| copy rate | levels 0–1 only, bench90 to 64 000 | with level 2 | writes acked on a zone still being copied |
|---|---|---|---|
| 3 000 items/s (measured) | 0/5 | 5/5 | 23 to 39 % |
| 10 000 items/s | 5/5 | 5/5 | 5 to 8 % |
| 30 000 items/s | 5/5 | 5/5 | 1 to 2 % |

The model keeps 0.5 core per copy at every rate; a faster copy must therefore be
cheaper per item (sealed zones sent in bulk). That is the first thing to measure.

## 10. Keeping the cadence of the doubling

Every quantity below is measured by a machine on itself; nothing is a constant
of the deployment.

- `g`: growth of its write density (writes per unit of address), so `T = ln 2 / g`;
- `I`: items it holds; `w`: its write rate; `w_in`: writes into the zones it gives;
- `R`: copy rate its last transfers reached (items/s, after contention);
- `L`: lead time to a receiver (boot, gossip, setup), from its own last launches.

**One transfer per machine per doubling.** At the cadence, each machine gives
half its writes once per `T`, in one transfer cut to fit. With copy before
cut-over that transfer lasts

    τ = (I / 2) / (R − w_in)

and the machine is quiet between two doublings if the **pace ratio**
`ρ = τ / T` stays below about one half. After exponential growth `I ≈ w T / ln 2`,
so `ρ ≈ w / (2 ln 2 (R − w_in))`: it does not depend on the period, only on how
fast copies are compared with writes. With `w` = 3 700, `w_in` ≈ 1 850 and
`R` = 3 000, `ρ` ≈ 2.3: copies cannot follow any doubling, which is what the runs
saw. `R` = 10 000 gives `ρ` ≈ 0.33.

**Lag, and what to do about it.** A machine compares two times:

    time to saturation  τ_sat = ln(1 / u) / g
    time to relief      τ_rel = L (if it needs a new machine) + setup + τ (copy before cut-over)

- `τ_rel < τ_sat / 2`: level 0;
- `τ_sat / 2 ≤ τ_rel < τ_sat`: level 1 (smaller zones, copies first);
- `τ_rel ≥ τ_sat` with a receiver available: level 2: the new machine takes the
  writes now, the copy converges after;
- no receiver within `τ_sat`: level 3, and the pooled boot launches
  `ceil((w e^{g L} − capacity) / (TARGET · capacity per machine))` machines so
  they arrive before the load does.

The fleet keeps pace with a doubling every `T` when `T > L ln 2 / ln(1 / HIGH)`
(section 3) and, to stay at levels 0–1, when `ρ < 1/2`.

## 11. Linear ramps: the steepest slope

A linear ramp adds `s` writes/s every second. What limits it is the free
capacity over the lead time:

    s_max ≈ (capacity − load) / L

From 2 machines carrying 2 000 writes/s (about 11 000 of capacity, `L` ≈ 22 s),
`s_max` ≈ 400 writes/s per second. Free capacity grows with the fleet, so the
bound is really on the relative slope `s / W`: with the fleet at `TARGET`,
`s / W < (1 / TARGET − 1) / L`, about 2.7 % per second for `L` = 25 s.

Model, linear from 2 000 to 64 000 (seeds 1 to 3):

| policy | holds | breaks |
|---|---|---|
| main as the runs used it | no slope: breaks between 12 000 and 23 000 writes/s at every slope from 2 to 800 writes/s per s | the paced copy cannot move the data of a hot donor |
| main without pacing hot donors | up to 100 writes/s per s | from 150 |
| peers, copy before cut-over (3 000 items/s) | 2 to 50 on every seed | 200 on two seeds of three |
| peers with levels | up to 200 on every seed, 400 on seed 1 | 800 (the first boot: 2 000 + 800 × 21 s is above the two founders) |

The current system has no safe slope in the model: it has a ceiling. The two
runs agree (both broke at 16 000). Removing the pacing of hot donors alone turns
the ceiling into a slope limit of about 100 writes/s per second.

## 12. The linear runs of 2026-12-01: hosts, not vnodes

aws-rem85-l50-unpaced-1201-131843 and its control ramped linearly from 2 000
(+50 writes/s a second, i4i.xlarge, 4 vnodes a host, copy pacing off in the
variant). The control stopped at 21 650 writes/s; the variant acked 28 800 at
30 000 with write p99 of several seconds from about 28 000. The fleet was not
short: there was about one host per 1 000 writes/s. The load was badly spread:
two hosts held 33 % of the address space at 429 s and still 32 % at 627 s,
the hottest host carried 3 600 then 4 200 writes/s, the mean about 1 000.

**What the model missed.** Its main moved load machine by machine. main splits
vnode by vnode: a vnode over its threshold gives half of itself to a free slot;
nothing bounds what its host keeps. `elastic.py` now has this split
(`main-vnode`). Fitted on these runs, a host saturates at 3 600 to 4 200 writes/s
with a copy running (0.75 ms a write, reads included) and **a copy under load
moves about 1 000 items/s**, against 3 660 unloaded. With those two numbers and
nothing else tuned, main-vnode gives at 20 000: 16 hosts, 49 vnodes, host skew
3.0, 31 % of the space on two hosts (run: 21, 74, 3.3, 33 %); paced, it breaks
at 22 800 (run: 21 650). Every earlier table used 3 000 items/s; they are
optimistic for anything that copies before it relieves.

`python3 ops/experiment/sizing/elastic.py linear` (5 seeds, to 64 000):

| variant | +50/s | +100/s | machines / needed (+50/s) | host skew at 30 000 |
|---|---|---|---|---|
| main, paced (control) | breaks at 22 800 | 14 200 | 1.83 | 5.5 |
| main, unpaced (variant) | breaks at 36 200 | 18 900 | 1.96 | 3.8 |
| hosts shed, copy then cut over | breaks at 9 700 | 9 700 | 2.35 | 5.3 |
| **hosts shed, grain by grain** | **holds** | **holds** | 2.78 | 2.7 |
| hosts shed, grain by grain, copy 3 000 items/s | holds | holds | 1.43 | 1.3 |
| hosts shed, levels | holds, 45 % of writes on a zone still copied | holds | 1.65 | 1.4 |

What follows:

- **Decide per host.** The trigger is the host's CPU (writes, reads, copies),
  and the share it gives is what brings the host back to its target. Splitting
  vnodes more finely on the same host changes nothing.
- **Hand over grain by grain.** A large piece whose right moves only at the end
  is worse than main at 1 000 items/s (9 700): its relief comes too late. The
  same pieces handed over grain by grain (each grain copied completely, then its
  right moves) hold both slopes. Every zone a receiver serves is complete, so
  the read guarantee of section 9 holds at levels 0 and 1. The size of a piece
  barely matters once grains move one by one.
- **The copy rate is now a cost.** At 1 000 items/s the fleet holds but needs
  2.8 times the machines (hosts wait for their copies, the pooled boots fill
  the gap); at 3 000 it needs 1.4. Measuring and raising the copy rate under
  load comes next.
- A target of 1 600 writes/s per host, as proposed after the run, is close to
  what this fleet ended up with at 1 000 items/s; the target stays a CPU share,
  so that a faster copy lowers the fleet by itself.

## 13. What the code does now (HOST-RELIEF-2)

The provisioner already answered a machine, not each of its vnodes
(HOST-RELIEF-1): the first vnode asking under host pressure owned the relief of
its machine, and the others were told it was handled. One relief at a time,
each half of one vnode's cell, is the slow shedding of section 12.

With `-hostReliefTarget` (AWS: `HOST_RELIEF_TARGET_PCT`), a machine above that
CPU target lets as many of its vnodes ask at once as its excess needs:

    pieces = ceil((1 − target / cpu) × applied writes/s of the machine / (writes/s of the requester / 2))

at most one per vnode it runs and at most 8 (`autoscale.ReliefPieces`). Each
piece is the usual dichotomy of the requester's cell. Copies stay one at a time
per machine (copy slots) and are handed over grain by grain as before, so the
read guarantee does not change. Without the flag nothing changes.

`scaling.copy_pacing: false` (agent `-copy-pacing=false`, AWS `COPY_PACING=false`)
stops slowing the copies of a machine over its CPU target, as the variant of
2026-12-01 did by patch.

The decision is the machine's, taken where the facts of the machine are: in this
code, the provisioner of host 0. Moving it to each machine's agent, which already
knows its vnodes and its CPU, is what PEER-SCALE does on `claude/scale-out-by-excess`;
the rule is the same function.

## 14. The runs of 2026-12-01 15:20: placements, not pieces

aws-rem85-shed-control-1201-152047 and aws-rem85-shed-host-relief-1201-152047
ran the provisioner of 6b314c1 on the +50 writes/s ramp, copy pacing off, the
second with `-hostReliefTarget 50`. They stopped at 13 900 and 22 850 writes/s.
What the data show (`live.jsonl`, the provisioner's and the vnodes' logs):

- **Copies do not follow the data.** Fleet-wide, transfers moved about 4 200
  zones/s while up to 20 000 items/s were written. A lane moved 640 zones/s per
  vnode on a host at 50 to 60 % CPU and 60 to 150 at 100 %: a lot of 512 zones
  spends about 70 % of its time in freeze, install and ack, half the passes move
  nothing, and the vnodes of a host share one lane. The two hosts that held a
  third of the address space never shed it (one stayed at 18.5 % from 211 s on).
- **Seats.** Up to 60 receivers waited at once for 5 to 9 active transfers;
  each made its machine refuse others, 34 of 40 at 363 s, most at 10 to 40 % CPU.
  1 451 of 1 650 placement decisions were "wait for a new machine"; the cap of
  40 machines was reached near 18 000.
- **The host relief barely ran.** 6 requests had the reason `host_pressure`; the
  rest had `writes`, since 50 writes/s per vnode makes every vnode ask (142
  requesters, 172 vnodes at 22 000). The fleet-wide pause of 2 s between launches
  served one of them every 2 s, in no order: the hottest founder asked 18 times
  and was served 6.
- **Host 0** was at 100 % CPU from 240 s with 1 000 to 1 300 writes/s: it runs the
  provisioner, the issuer and the bootstrap founder; summary traffic (6.5 GB,
  600 000 calls) was the largest by far.

`prov` in `elastic.py` adds what the model lacked: a lane per host that slows
with the donor's CPU as measured, a receiver that takes an eighth of its donor's
cell, holds its machine from its start to the end of its copy, and the 2 s
pause. Fitted (`PROV_1520`: 1 ms of CPU a write, 700 items/s a lane), it gives
153 to 162 vnodes, 31 to 37 % of the writes on two hosts and the hottest host at
4 000 to 4 400 writes/s at 20 000 (run: 157, 37 %, 3 850), and stops at 19 000 to
22 000. `python3 ops/experiment/sizing/elastic.py provisioner`:

| variant, +50 writes/s a second | held | breaks at | two hottest hosts at 20 000 |
|---|---|---|---|
| as the runs | 0/5 | 19 500 | 36 % |
| receiver started only when its donor's lane is free | 0/5 | 14 350 | 53 % |
| a waiting receiver does not hold its machine | 0/5 | 20 500 | 39 % |
| hottest first, 2 s kept | 0/5 | 54 850 | 19 % |
| no pause, any order | 3/5 | 58 150 | 12 % |
| **no pause, hottest first** | **5/5** | - | 10 % |
| no pause, hottest first, only hot machines ask | 0/5 | 18 000 | 44 % |

At +100 writes/s a second only "no pause, hottest first" holds (5/5).

- The limit is how many placements the fleet makes, and for whom. A donor
  whose CPU reaches 100 % copies too slowly to ever come back; it must be served
  before, and many receivers must be prepared at once so that its lane never
  waits.
- Starting a receiver only when its donor can copy, or freeing the seat of a
  waiting receiver, both make it worse: the lane idles between two transfers,
  or fewer machines are launched, since a held seat is what makes the fleet boot.
- Letting only hot machines ask is worse too: the early splits of cool vnodes
  are what spread the load over the new machines.

In the code: `-apiCooldown` (AWS `API_COOLDOWN`, 2 s by default, 0 for none) and,
with `-hostReliefTarget`, the placement batch serves the requester whose machine
is hottest first (`heatOf`, in steps of 5 %).

## 15. Why a hot vnode keeps its range: one split followed to the end

aws-rem85-hot-first-no-pause-1201-164730 stopped when 2q7v… refused 102 207
writes. Its life, from `live.jsonl`, its node log and the provisioner's log:

| t | what happened |
|---|---|
| 50 s | 2q7v is born with 12.5 % of the space, half of its founder: the split is right. |
| 55–200 s | It asks for a receiver every 15 s, its host at 6 to 50 % CPU, 20 000 to 120 000 items. Twelve answers are `waiting_for_capacity`: "no machine with headroom that the split relieves", while 2 to 5 machines were admissible by CPU. |
| 221 s | First receiver. Its host is at 87–100 % CPU and it holds six times the data. |
| 242–282 s | It asks again with one, then two transfers out still open: three more children queue behind the same lane. |
| end | 11.8 % of the space, 2 400 writes/s. Its children got 0.5, 0.1, 0.1 and 0.01 % instead of successive halves. |

Over the run, 164 splits each aimed at half of their parent's cell (a fork bit
at or past the guard splits a cell by that bit: half the addresses, donor-only,
nothing taken from another vnode). Children received a median 19 % of their
parent, 14.5 % for those born after 200 s. The geometry is not the limit; three
mechanisms are:

1. **Copy before cut-over does not end on a hot donor.** A grain's right moves
   once the grain is copied; meanwhile the half keeps receiving its writes on the
   donor, and the grains not moved yet grow. 2q7v's half received 700 to 1 000
   writes/s; its lane sent a few hundred zones/s at 90–100 % CPU. The view gives
   15/16 of the cell to the children, the data stays with the parent.
2. **Placement judges relief by items** (`reliefRule`): the receiver's items per
   core, plus half the vnode's, must stay under the donor machine's. A young vnode
   carrying many writes on a young host has few items, every existing machine
   looks fuller, so it waits for a new machine, and the fleet started one at a
   time (`receiverWindow` = 15 % of 4 machines = 1): 4 machines at 50 s, 13 at
   196 s. Writes follow the address share, not the items already stored.
3. **A hot vnode stacks children.** `holdAutoscaleForTransfers` stops waiting as
   soon as the vnode holds a delegatable right, which a donor always does, and
   the `writes` signal ignores transfers out. Each child takes half of what the
   view leaves the parent, queues behind its lane and holds its machine
   ("vnode still joining"): 60 to 100 joining vnodes for 5 active transfers.

`prov` now models the three (the items rule, children stacking, the boot window
of `bootWave`, grains that keep receiving writes until they move) and gives the
runs' stop at 11 500 to 38 750 writes/s with 40 hosts at 20 000.
`python3 ops/experiment/sizing/elastic.py provisioner` (5 seeds):

| variant | held | breaks at (writes/s) | two hottest hosts at 20 000 | hosts at 20 000 | longest wait for a seat, fleet under its cap (s) |
|---|---|---|---|---|---|
| +50/s, 2 s between placements (run 16:32) | 0/5 | 16250 | 33% | 40 | 38 |
| +50/s, no pause, hottest first (run 16:47) | 0/5 | 21950 | 26% | 40 | 78 |
| +50/s, + relief by load | 0/5 | 23300 | 32% | 40 | 102 |
| +50/s, + one child at a time | 0/5 | 14850 | 26% | 40 | 36 |
| +50/s, + a machine per waiting lane | 5/5 | - | 10% | 40 | 52 |
| +50/s, + the fleet the measured writes need | 0/5 | 13000 | 54% | 12 | 614 |
| +50/s, + two spare machines | 5/5 | - | 6% | 40 | 14 |
| +50/s, coded: load, a machine per waiting lane, two spare | 5/5 | - | 6% | 40 | 14 |
| +50/s, coded + new zones born at the receiver | 5/5 | - | 6% | 40 | 16 |
| +100/s, 2 s between placements (run 16:32) | 0/5 | 14200 | 47% | 39 | 46 |
| +100/s, no pause, hottest first (run 16:47) | 0/5 | 16100 | 47% | 40 | 94 |
| +100/s, + relief by load | 0/5 | 13600 | 56% | 40 | 60 |
| +100/s, + one child at a time | 0/5 | 12000 | 60% | 17 | 28 |
| +100/s, + a machine per waiting lane | 0/5 | 40500 | 18% | 40 | 68 |
| +100/s, + the fleet the measured writes need | 0/5 | 24000 | 35% | 12 | 450 |
| +100/s, + two spare machines | 5/5 | - | 9% | 40 | 8 |
| +100/s, coded: load, a machine per waiting lane, two spare | 5/5 | - | 9% | 40 | 10 |
| +100/s, coded + new zones born at the receiver | 5/5 | - | 7% | 40 | 18 |
| +200/s, 2 s between placements (run 16:32) | 0/5 | 11200 | 61% | 12 | 44 |
| +200/s, no pause, hottest first (run 16:47) | 0/5 | 11400 | 58% | 12 | 90 |
| +200/s, + relief by load | 0/5 | 11400 | 63% | 12 | 94 |
| +200/s, + one child at a time | 0/5 | 11400 | 69% | 7 | 38 |
| +200/s, + a machine per waiting lane | 0/5 | 38400 | 26% | 22 | 84 |
| +200/s, + the fleet the measured writes need | 0/5 | 40400 | 25% | 14 | 282 |
| +200/s, + two spare machines | 2/5 | 64000 | 13% | 40 | 10 |
| +200/s, coded: load, a machine per waiting lane, two spare | 0/5 | 64000 | 14% | 40 | 10 |
| +200/s, coded + new zones born at the receiver | 5/5 | - | 9% | 40 | 20 |

What follows, fix by fix:

- **Relief by load alone, or one child at a time, changes nothing** or makes it
  worse: the seats are short because the fleet is short, and a single child whose
  copy cannot end blocks its parent for good.
- **A seat must exist before the request.** Two empty machines kept booted ahead
  of the requests (SPARE-1) bring the longest wait for a seat from 78–102 s to
  10–14 s, and hold +50 and +100 writes/s a second to 64 000 with copies first.
  A machine per waiting lane (BOOT-WAIT-1) holds +50 only.
- **Past +100 writes/s a second, copies first cannot follow**: at +200, 0 to 2
  of 5 hold with every placement fix. New zones born at the receiver (BIRTH-1)
  hold +200 on every seed.

In the code (`claude/host-shed`), all opt-in:

| option | AWS | rule |
|---|---|---|
| `-reliefByLoad` | `RELIEF_BY_LOAD=true` | RELIEF-LOAD-1: a machine whose CPU plus the receiver budget stays under the target relieves a donor that measures its CPU (`autoscale.PlaceWith`) |
| `-bootPerWaiter` | `BOOT_PER_WAITER=true` | BOOT-WAIT-1: at least one boot per source lane left waiting (`receiverWindow`) |
| `-spareMachines N` | `SPARE_MACHINES=2` | SPARE-1: boots keep N empty machines ahead of the requests (`spareBoots`) |
| `-apiCooldown 0` | `API_COOLDOWN=0` | no fleet-wide pause between launches |
| `-hostReliefTarget 50` | `HOST_RELIEF_TARGET_PCT=50` | HOST-RELIEF-2, and the hottest machine placed first |

## 16. BIRTH-1: new zones are born at the receiver (specification, not coded)

For a donor that copy before cut-over cannot relieve: its CPU at CRITICAL, or
writes into the cell to give at least its measured export rate.

1. **Fence and record the boundary.** Under the same serialization as
   zone creation and authority changes, the donor commits a grant for the
   receiver and stops creating zones in the granted cell. This commit
   identifies an immutable existence set for that grant. It covers zones
   with records and zones that still hold receipts, tombstones, or other
   state required when applying or replaying writes. Existing zones
   stay writable at the donor until their ordinary cutover.
2. **Install the grant.** The receiver persists the grant and its copy of
   the existence set before accepting creates. An exact sorted set is
   sufficient. A Bloom filter may also be used if its input is the full,
   fenced set and its version and integrity are checked. Materializing
   the set may run from a pinned snapshot. Its cost and time to the first
   writable address need measurement at realistic cardinalities.
3. **Resolve writes and reads.** Installed zones are served by the
   receiver. A negative in the validated set permits creation at the
   receiver. For a possible member, the donor resolves the zone to its
   current owner or returns a definitive negative for the same grant.
   An absent record, incomplete scan, timeout, or earlier epoch cannot
   authorize creation. Reads follow the same ownership decision and
   report unavailability if the owner cannot establish the answer.
4. **Transfer existing zones.** These move grain by grain with their
   complete state and the existing durable cutover. The granularity of
   authority is the zone, including the case where a prefix has records
   at its own address as well as descendants.
5. **Recover and finish.** The donor's fence survives restart, and replay
   of a grant or confirmation is idempotent. A receiver activation must
   match the current grant and epoch. Once the receiver can create,
   timeout and donor restart cannot re-enable donor creation. A later
   transfer or fold consumes the affected rights explicitly. Before the
   final regional grant supersedes this one, all old-zone authority and
   receiver-born state must be accounted for.

There is at most one writer for each zone. Its reads see a state held by
its current writer. This rule leaves the existing consistency guarantees
for region reads and aggregate totals in force. Under fresh-zone inserts,
the set of zones left to move is fixed. With updates to existing zones,
the remaining copy still needs enough bandwidth or the existing finite
fence and catch-up. A donor failure can make its unmoved zones unavailable,
and a receiver failure has the durability consequences of losing any sole
owner.

Before implementation, add the creation fence and recovery rules to the
protocol invariants and check an explicit model with create-versus-fence
races, false positives, overlapping grants, late messages, restarts,
folds, and reads during partial installation. Check single writer,
monotone handoff of acknowledged state, and replay safety. The simulation's
`transfer='right'` approximates the workload where each insert creates an
unused zone. It does not exercise the proof or recovery paths above.

## 17. The run of 2026-12-01 17:37: it holds, with too many machines

aws-rem85-warm-50-spare-1201-173709 ran `SPARE_MACHINES=2 BOOT_PER_WAITER=true
RELIEF_BY_LOAD=true` with no pause and the hottest machine first. It held 64 000
writes/s for 45 s (63 935 acks/s, write p99 1.05 s on that step, 65 ms near
32 000); the two hottest hosts carried 8.5 % of the writes at 16 000, against
43.5 % before. As the model said.

But the fleet reached its cap of 40 hosts at 8 675 writes/s (181 s), with
213 vnodes, and was at 36 % mean CPU; it was at 95 % only at 64 000. The
machines follow the number of vnodes, not the load: every vnode over 50
writes/s splits, about 350 vnodes in the end; each split takes a seat for its
whole join, a machine takes one join at a time, and the spare machines are
consumed and replaced. The model gives the same: 40 hosts at 8 000.

Fewer splits do not fix it with copies first: splitting over 200 or 400
writes/s, packing receivers onto existing machines, three joins a machine or
boots from the CPU forecast either keep 28 to 40 hosts at 8 000 or break. Many
small early splits are what keeps copies short enough; big splits on hot
machines cannot copy fast enough. Births at the receiver remove that trade-off:

| +writes/s a second | copies first, as run 17:37 | lean, with births |
|---|---|---|
| 50 | holds, 40 hosts at 8 000 and 20 000 | holds, 10 then 18 |
| 100 | holds, 32 then 40 | holds, 11 then 19 |
| 200 | breaks at 64 000 on 5 seeds | holds, 8 then 25 |

Lean (`prov-lean`): only a machine over the target asks, for the pieces its
excess needs (HOST-RELIEF-2); boots follow the measured CPU at a 50 % target
(the provisioner's `-bootCPUTarget 50`), plus two spare machines; receivers go
to existing machines with headroom first; new zones are born at the receiver
(BIRTH-1). The longest wait for a seat is 0 to 4 s.

## 18. A fleet that follows the load, copies still first

Section 17 blamed copies first for the 40 hosts at 8 675 writes/s. A closer look
in the model finds a cheaper cause: the splits come in waves.

**Waves.** Splits are exact halves, so vnodes of one generation have the same
width and, under a uniform load, the same write rate. They cross the 50 writes/s
threshold within a few seconds of each other, and every one of them asks for a
receiver at once. A machine takes one join at a time, so each ask that finds no
seat boots a machine (BOOT-WAIT-1) and each spare that is used is replaced
(SPARE-1): the fleet grows to the peak of the wave, and does not come back down.
Between waves, these machines sit at 20 to 40 % CPU.

**Fix, with the same mechanics.** Four settings, two of them new code:

- SPLIT-SPREAD-1 (`scaling.writes_spread`, agent `-writes-spread`,
  `WRITES_SPREAD`): each vnode draws its own threshold in [w, (1+s)·w] from a hash
  of its name. With w = 100 and s = 1, thresholds lie between 100 and 200 writes/s;
  vnodes of one generation split over the whole growth between the two, not in
  one burst. The decision stays the vnode's own.
- Two copies out of a host at once (`COPY_SLOTS=2`, already a flag). With one,
  a host is relieved only as fast as one copy, and the fleet must be wide to
  relieve in parallel.
- RECV-LANES-1 (`limits.receiver_slots`, agent `-receiver-slots`,
  `RECEIVER_SLOTS`): two warm preloads into a host at once, instead of one. The
  coded rule for concurrent receivers (`admitsConcurrentReceiver`: CPU under
  30 %, and under 50 % with 12.5 % reserved per join) already lets a host take
  several receivers; with one preload lane, the second waits behind the first
  and holds its donor's copy slot.
- One spare machine instead of two (`SPARE_MACHINES=1`).

Constants fitted on the runs of 2026-12-01 (`PROV_1520`), 5 seeds, to 64 000
writes/s, `prov-steady` in `elastic.py`:

| profile, variant | held | two hottest at 20 000 | hosts at 8 000 → 20 000 → 48 000 | longest seat wait (s) |
|---|---|---|---|---|
| +50/s, coded (run 17:37) | 5/5 | 6 % | 40 → 40 → 40 | 14 |
| +50/s, steady | 5/5 | 11 % | 13 → 27 → 40 | 2 |
| +50/s, steady without the spread | 5/5 | 7 % | 40 → 40 → 40 | 4 |
| +50/s, steady, splits over 50 writes/s | 5/5 | 7 % | 23 → 40 → 40 | 4 |
| +50/s, steady, two spare machines | 5/5 | 9 % | 16 → 34 → 40 | 2 |
| +100/s, steady | 5/5 | 10 % | 13 → 28 → 40 | 4 |
| +100/s, steady, one copy out a host | 0/5 (23 800) | 31 % | 12 → 27 → 40 | 4 |
| +100/s, steady, one preload into a host | 0/5 (29 000) | 26 % | 11 → 28 → 40 | 4 |
| bench90, coded (run 17:37) | 5/5 | 6 % | 40 → 40 → 40 | 8 |
| bench90, steady | 5/5 | 11 % | 12 → 30 → 40 | 6 |
| bench90, steady without the spread | 5/5 | 6 % | 26 → 40 → 40 | 2 |

The spread does most of the saving; the two lanes are what keep it from
breaking: fewer, later splits need each host to shed faster. At +200/s no
setting with copies first holds (section 17); births at the receiver remain the
answer there.

**What is left.** At 20 000 writes/s, 10 hosts at 60 % would do; the steady
fleet has 27, at about 40 % mean CPU. The floor is now the slots: 197 vnodes on
8 slots a host need 25 hosts. Twelve or sixteen slots a host bring it to 21 on
linear growth, but bench90 then holds only 4/5 and 2/5. At the top, 40 hosts
are needed anyway (95 % CPU at 64 000 in run 17:37).

## 19. To 1 000 000 writes/s: the split threshold, the boots, and re-splitting

bench90 to 1 024 000 writes/s, no cap on hosts, births at the receiver (BIRTH-1),
addresses of 96 bits (no narrowest vnode in practice), 2 seeds. Hosts and writes
per host at the end of each plateau.

| variant | holds | hottest host ever | 64k | 256k | 1M |
|---|---|---|---|---|---|
| section 18 (split 100–200, a machine per waiting request) | 2/2 | 0.70 | 114, 561 | 463, 552 | 1 826, 561 |
| split only while the host, projected 31 s ahead, is over 50 % CPU (SPLIT-HOST-1) | to 256k | 0.75 | 111, 576 | 433, 591 | — |
| split 200–400 | 0/2 at 1M | 1.00 | 68, 941 | 236, 1 084 | breaks |
| boots from the CPU forecast at 50 % | 0/2 at 1M | 1.00 | 63, 1 015 | 222, 1 153 | breaks |
| split 200–400 + re-split | 2/2 | 0.89–0.93 | 71, 901 | 283–289, ~900 | 1 143–1 180, ~880 |
| CPU-forecast boots at 50 % + re-split | 2/2 | 1.00 (delay ≤ 0.14 s) | 62, 1 032 | 222, 1 153 | 939, 1 090 |

- **The host gate on splits changes almost nothing**: in a doubling, every host's
  projection crosses the gate, and every request without a seat still boots a
  machine. What sizes the fleet is the boot rule, not the threshold.
- **Re-split** (`resplit`): with births, a receiver inherits the writes of its
  halves at once, and they double while their copies wait. A vnode still copying
  in could not split again; a receiver with three joins reached 100 %. Letting it
  split, its piece's zones not copied yet going straight from their writer to the
  new receiver, is what makes the leaner fleets hold to 1M. One writer per zone
  still holds (a zone not copied yet has its first writer until its grain moves);
  the forwarding chain gets one more step. To add to BIRTH-1's invariants.
- **Writes per host stay flat with scale**: about 1 000 to 1 150 from 64k to 1M
  with CPU-forecast boots, 900 with split 200–400; half the hosts of section 18.

## 20. The runs of 2026-12-02 against the model

Three AWS runs on 9edf310 (`rem85-steady`): +50/s to 32 000 with and without the
spread, +200/s to 32 000. All held; none tripped the sentinel.

**What the model got right.**
- Without the spread: 40 hosts at 8 675 writes/s (model: 40 at 6 550–8 000).
  The provisioner log shows the waves themselves: each burst of 15–23 copies
  waiting for a receiver (near 2 500 and 6 000 writes/s) boots a wave of hosts,
  12 → 28 → 40.
- With the spread: no such burst before 11 000 writes/s, and the fleet follows
  the model (13 hosts at 8 000, model 11–12).
- +200/s: hosts within one or two of the model (7+11 booting at 8 000, model
  8–9+7–9; 20+11 at 16 000, model 21–25+8–12; 40 at 22 700, model 38–40 at 24 000).

**What it missed.** With the spread at +50/s, the fleet jumped from 16 to 40
hosts between 11 000 and 14 500 writes/s (model: 22 at 16 000), and from
13 000 writes/s to the end 4 to 8 hosts stayed above 90 % CPU (model: none, its
hottest at 60 %). The hot hosts are the first ones, the largest donors (up to
1 159 outgoing copies; hosts that arrived after 10 000 made none), and machine 0,
which also runs the provisioner: at 100 % with 524 writes/s, while new hosts
apply 1 600–2 000 writes/s at 55–74 %. The writes were still served (p99
131 ms): the CPU went to copies.

**Fit.** Two costs the model lacked: an active outgoing copy keeps its donor
busy whatever it moves (`COPY_FIXED`, about one core: freeze, install, ack and
empty passes, measured on 2026-12-01), and the control plane on machine 0
(`CONTROL`, about 2.5 cores at 40 machines). Copies take the CPU the writes
leave (`copy='slack'`). With HOST-RELIEF-2 judging that CPU, the donors stay
over its target and ask receivers in bulk: the jump. The fit (`STEADY_1202`) is
rough: 18–21 hosts at 8 000 (13 measured), 40 at 15 000–16 600 (15 025), 2–4
hot hosts (4–8).

**In the fitted model**, two seeds each, +50/s and +200/s to 32 000:

| variant | holds | hosts over 90 % after 13 000 | 40 hosts at |
|---|---|---|---|
| as run | 4/4 | 2–7 | 15 000–24 600 |
| HOST-RELIEF-2 off, or judging write CPU only | 0/4 | 3–6 | 23 650–30 600, or never |
| one copy out a host | 1/4 | 1–3 | 20 350–29 400 |
| births at the receiver (BIRTH-1) | 4/4 | 1–3 (machine 0) | 18 450–21 800 |
| BIRTH-1 + re-split | 4/4 | 1–1.5 (machine 0) | 18 200–20 200 |

The hot donors are the cost of copying before the cut-over; relieving them by
CPU is what keeps them from breaking, and what boots the fleet in bulk. Births
at the receiver take the writes off a donor without making it copy first.
Machine 0 stays hot in every variant: the control plane needs its own share
(no vnodes there, or a separate machine).

## 21. Weights and priorities of a move; a control host (CTRL-HOST-1)

**What a move is worth.** A move gives the donor the CPU of the writes it
takes away; it costs the donor the CPU of the copy, and that cost depends on
the donor: a lane moves about 640 zones/s at 50–60 % CPU and 60–150 at 100 %
(2026-12-01), with about a core taken whatever it moves (section 20). The same
relief costs 4 to 10 times more on a saturated donor. Hence: relieve early;
within a vnode, the zones with the most writes per item first (equal on the
uniform bench); at a receiver, admit by weight, the CPU of the writes it
inherits plus the copy, against its headroom, rather than one join under 30 %.

**In the fitted model** (`STEADY_1202`), 5 seeds, +50/s and +200/s to 32 000,
cap of 40 hosts; hosts over 90 % from 13 000, machine 0 apart:

| variant | holds | hosts over 90 % (+50 / +200) | machine 0 CPU |
|---|---|---|---|
| as run | 8/10 | 1.1–3.7 / 3.1–5.7 | 79–100 % |
| relief from 45 % | 6/10 | 0–2 / 3.0–4.6 | 67–100 % |
| control host | **10/10** | 1.7–3.4 / 3.4–6.6 | **67–69 %** |
| control host + relief from 45 % | **10/10** | **0–1** / 2.2–6.0 | 69–70 % |

Receivers admitted by weight cut the requests refused tenfold to a
hundredfold and leave hosts unused, but break: a receiver filled to its target
becomes the next hot donor while the load grows (0/4, section 20 runs).
Copies given priority over writes break too.

**CTRL-HOST-1** (`-controlMachine`, `CONTROL_HOST=true`): the provisioner's
machine reports no free slot to placement, so it never receives; its vnodes
prepare one receiver each (up to 8) as soon as they ask; an emptied control
machine is not counted as a spare. In the model it is what keeps the +200/s
ramp from breaking (3/5 to 5/5), and early relief is safe only with it.

**Not implemented:** admission by weight, until BIRTH-1 takes the copy off
the donor; on +200/s, 2 to 6 hosts stay over 90 % whatever the setting.

## 22. Conditional summary polls (SUM-POLL-1)

A parent polls each child host for every boundary below its zones. On
2026-12-02 the profile of a steady run spent most of the summary CPU in
these polls, whose answer barely changes from one poll to the next.

The poller now keeps, per host, the status (holder, epoch, revision) read
before the first page of its last poll and sends it as `Since`. The host
marks each boundary with the revision after the one current when it was
queued (`changedAt`), so a poll since a status leaves out exactly the
boundaries not queued after it. No digest or signature is needed: the
tree's revision already orders statuses and queues.

The host answers in full (`SummaryDelta` false) whenever it cannot vouch
for the delta: another epoch, a revision it never gave, or a mark older
than `fullFloor`. `fullFloor` moves on a refold (boundaries can move or
vanish without being queued), on an inventory rebuild, and on a change of
completeness. Writes not yet drained are queued before the delta is read,
and a boundary emptied since the mark travels as an explicit zero, because
a delta is not followed by the missing-key repair. The poller polls in full
when its own view changed since the mark, and one poll in eight is full.

The host keeps queued boundaries in last-change order, with one entry per
boundary. Requeueing moves the existing entry to the front. A delta stops
at the first unchanged entry, checks the selected keys against the current
boundary inventory, and resolves parents only for those candidates. It
sorts the surviving keys for the existing lexical page cursor. Full polls
still use the boundary inventory and retain the same repair rules.

In a local benchmark of 16,384 boundaries with a real parent scope and 1%
of the boundaries queued between polls, the partial poll went from 2.64 ms
and 2.69 MB allocated to 0.38 ms and 0.17 MB. The full poll stayed around
32 ms. Inventory rebuilds and full polls during topology changes still
need to be measured on the fleet.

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
