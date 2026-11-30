# A cold fold by delegable zone

**Status: implemented (UNIT-1). Folds ran on AWS on 2026-11-30 (see "The
pause on AWS"); the other AWS figures below are a model. A join is given
unit by unit too since 2026-11-30: see
[scale-out-under-a-doubling-load.md](scale-out-under-a-doubling-load.md).** Code: `internal/storage/unit.go`,
`internal/mesh/unit.go`, `internal/storage/fold_cost_bench_test.go`,
`ops/experiment/sizing/fold_rate.py`.

A fold moves every zone of a cold vnode to its sibling. Until 2026-11-29 it
moved them as a hot handoff does: in lots sized so that a write waits 40 ms at
most. A cold vnode has almost no writer to protect, and it paid the full
price of that protection for each zone.

## What a fold cost

One fold of 30 000 one-record zones between two local vnodes, with lots:

| Lots in flight | Zones per lot | Duration | Zones per second |
| ---: | ---: | ---: | ---: |
| 1 | adaptive, about 120 | 17.0 s | 1 760 |
| 1 | 2 048 | 16.5 s | 1 820 |
| 2 | 512 | 11.6 s | 2 580 |
| 4 | 512 | 11.8 s | 2 540 |
| 8 | 512 | 11.5 s | 2 610 |

Larger lots changed nothing: the cost was per zone, not per lot. Two lots in
flight used the machine's two cores; more gained nothing. Sending the zones
with the install, without the warm copy, took the same time (16.7 s).

The data was a tenth of the work. The rest kept the books of each zone: a
state row when the zone is listed, another when it freezes, a certificate, an
acknowledgement, a copy of the frozen snapshot; at the survivor a staged
copy, its state, then the same records written a second time.

On AWS a fold moved 300 to 500 zones a second. There a durable commit costs
about 6 ms (EBS; the write p50 was 8 ms), and a lot needs four. The lot size
adapts to the 40 ms pause; with such commits the model below puts it at 16
zones, and the commits become the main cost. The lot sizes of that run were
not recorded.

## The unit

A **unit** is a delegable zone: an address prefix inside a right of the
vnode, whose content fits a byte budget. `HandoffGrainBytes` finds one by
reading row metadata in address order until the budget is full. The budget
follows the pause its last units caused (goal 100 ms, between 256 KiB and
16 MiB), as the grain budget does. There is no bound in zones.

A unit is transferred whole. Its zones have no state of their own on either
disk.

## The transfer of one unit

S is the cold vnode, T its sibling.

| Step | Where | What happens |
| --- | --- | --- |
| carve | S | The right is partitioned in one commit; the unit is pinned for T. The rest stays writable at S. No zone is listed. |
| admit | S, T | The ticket, as for any transfer. |
| copy | S → T | S reads the unit and sends it in requests of 1 MiB. T seals and decodes each zone on arrival and keeps it in memory. No writer lock is taken on either side. |
| freeze | S | One commit: the unit refuses writes. |
| seal | S | S lists the frozen unit and compares each zone's sequence with the one it copied. What was written or born since is sent again. Then one commit gives the cession its digest and barrier and consumes the right. |
| install | T | One request carries the cession. T checks the digest of what it holds, then writes the rows, installs the right and merges the rights that became siblings, in one commit. |
| complete | S | One commit; the writes that waited go to T. |
| collect | S | The rows S ceded are dropped behind the cutover, 256 zones a commit. |

About ten commits for a unit of a thousand zones, against four for each lot of
16 to 120 zones. The certificate is the cession of a region, the one a grain
ends with: other vnodes route with what they already understand.

## Concurrency

- **The copy of the next unit overlaps the cutover of the current one.** One
  unit is copied ahead. Its copy holds a slot of the host (HOST-COPY-1) and
  is paced like a warm lot; a frozen unit never waits for either.
- **One unit frozen at a time** per fold. The survivor has one writer; two
  frozen units would only make both pauses longer.
- **The rows a unit ceded are dropped in a third lane**, so the next cutover
  does not wait for them.
- **Folds of different pairs** stay independent, as before.

The survivor bounds what it keeps of units not installed (64 MiB): beyond
it, it drops the spools of other units and their sources send again. The
design had the survivor grant a credit in bytes; one unit ahead needs none.

## The order of the units

Carving a unit from a right leaves one remainder per bit the unit fixed,
each deeper than the one before. The survivor merges two rights when they
differ by one bit. Sent in any order, two pieces that are not siblings can
merge, and their own siblings then stay apart for good: a test that took the
first right of the list ended with 18 rights for one.

The source takes **the deepest remainder first** (`DeepestRight`). The pieces
then arrive in the order of a depth-first walk: at one depth the survivor
holds only a piece and its sibling, and the right comes back whole. A fold
called off half way leaves the remainders of that walk; the next fold takes
the deepest first and continues it. The rule is local to the source and
needs nothing from the survivor.

## What stays peer to peer

- S alone chooses the unit, freezes it and proves it. T alone admits it. No
  third vnode, no view of the fleet, no coordinator.
- One writer at any instant: S until the freeze, none during the pause, T
  from its install. The right leaves S in a durable commit before T uses it.
- Reads never stop: S answers until T's install, T afterwards.
- A unit's boundary is its address prefix, carried by the cession.

## Failures

| When | What is left | Recovery |
| --- | --- | --- |
| S stops before the freeze | The unit is still S's and writable | S resumes the unit and copies it again |
| T stops, or holds another content | S holds the frozen unit | T refuses the install with a sequence error; S sends the unit again |
| S stops after the freeze or the seal | The phase is durable at S | S sends the unit whole, seals if needed, installs |
| The install's answer is lost | T owns the unit | The install is repeated; T answers that the ticket is closed |
| Heat, or the pair changes | Some units are at T | The fold stops between two units. What moved stays, the rest stays at S, both unsealed |
| A pass of the fold reaches its deadline | Units are copied, none frozen | The carving stops; the copied units are cut over all the same. The next pass carves the rest |

No copy cursor is durable. `TestColdFoldRecoversEveryMessageCut` and
`TestColdFoldResumesAUnitFromEveryCut` cut before and after every message and
reopen both disks.

## Measured, 2026-11-29

`BenchmarkFoldCost`, without network, in µs per zone:

| | Source | Survivor |
| --- | ---: | ---: |
| Lots of 128 | 132 | 175 |
| Units | 32 | 55 |
| Read and seal, write once: the floor | 23 | 13 |

The lots a fold used prepared their fence while the zones were still written
and cost a little more: 161 and 206. The source of a unit also drops what it
ceded, 46 µs per zone, which the lots left to a later pass.

The same fold of 30 000 zones between two local vnodes, five runs:

| | Lots | Units |
| --- | ---: | ---: |
| Duration | 17.0 s | 4.4 to 5.4 s, rows dropped at the source included |
| Zones per second | 1 760 | 5 600 to 6 800 |
| Pieces | about 250 lots | 16 to 26 units |
| Longest pause of writes | about 100 ms | about 200 ms on the first units, 60 to 110 ms once the budget has adapted |

Four local vnodes holding 60 000 items contracted to one in three folds. The
full audit passed before and after: every acknowledged key, no zone owned
twice. With 8 writes a second during the contraction, the 2 639 writes were
all acknowledged and found by the audit; three of them waited between 131 and
262 ms, none longer. In that run the longest pause of a unit was 325 ms.

## What the model says of AWS

`fold_rate.py` adds the measured costs: CPU per zone, plus the commits of a
piece divided by its zones. It reproduces the local rates of both ways and
the AWS rate of the lots (380, for 300 to 500 measured) with two fitted
values: 6 ms a commit, and CPU work twice slower where six vnodes fold on one
machine.

| On AWS | Zones per piece | Pause of writes | Zones per second, one fold |
| --- | ---: | ---: | ---: |
| Lots | 16 | 21 ms | 380 |
| Units, one copied ahead | 256 | 52 ms | 2 600 |

For the fleet of 2026-11-29 (198 vnodes, 4 million items) the model gives a
contraction of 23 minutes with lots, for 20 min 49 s measured, and about 10
minutes with units. Then the cool windows are the floor: four rounds of two
minutes, 8.3 minutes with folds that cost nothing. The model underestimated
the run of the machine-guided rule, which was not at rest after 30 minutes.

## What this does not decide

- **The volume copied.** A contraction still copies about 1.7 times the
  corpus. Units make each copy cheaper, not rarer.
- **Hot handoffs.** They keep their lots. A unit copied, caught up, then
  frozen is the usual live migration and could replace them, and their code.
- **The cool window after a fold.** It becomes most of a contraction.
- **The admission.** It keeps its two commits on each side; one would do.
- **The pause on AWS.** The 37 folds of 2026-11-30 moved 1 155 to 7 452
  zones a second (median 3 660), above the model. Their longest pause was
  591 ms at the median and 2.15 s at most, far over the 100 ms goal: the
  budget started at 1 MiB and only halves after a pause over 200 ms. It now
  starts at its minimum, 256 KiB, and grows. Not measured on AWS since.
- **The capacity at the install.** The survivor's pin admits the whole fold
  under 45% of its capacity. An install refused for capacity after the seal
  can leave its unit frozen until installation succeeds. Admission is a
  capacity margin; it cannot bound recovery during a receiver failure or
  persistent refusal. The same limitation applies to the pass deadline.
- **The merge of rights in general** is still greedy on any bit. Units
  avoid its trap by their order; the grains of a hot handoff do not.
