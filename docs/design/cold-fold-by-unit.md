# A cold fold by delegable zone

**Status: a design, with a benchmark and a model. No protocol code is written.
The costs of today are measured; the costs of the proposal are its measured
floor, doubled.** Code: `internal/storage/fold_cost_bench_test.go`,
`ops/experiment/sizing/fold_rate.py`.

A fold moves every zone of a cold vnode to its sibling. Today it moves them as
a hot handoff does: in lots sized so that a write waits 40 ms at most. A cold
vnode has almost no writer to protect, and it pays the full price of that
protection for each zone.

## What a fold costs today

One fold of 30 000 one-record zones between two local vnodes, 2026-11-29:

| Lots in flight | Zones per lot | Duration | Zones per second |
| ---: | ---: | ---: | ---: |
| 1 | adaptive, about 120 | 17.0 s | 1 760 |
| 1 | 2 048 | 16.5 s | 1 820 |
| 2 | 512 | 11.6 s | 2 580 |
| 4 | 512 | 11.8 s | 2 540 |
| 8 | 512 | 11.5 s | 2 610 |

Larger lots change nothing: the cost is per zone, not per lot. Two lots in
flight use the machine's two cores; more gain nothing. Sending the zones with
the install, without the warm copy, takes the same time (16.7 s).

`BenchmarkFoldCost` separates the two sides, without network, in µs per zone:

| | Source | Survivor |
| --- | ---: | ---: |
| Today, lots of 128 | 161 | 206 |
| Read and seal, write once (units of 2 048) | 23 | 13 |

The data is a tenth of the work. The rest keeps the books of each zone: a
state row when the zone is listed, another when it freezes, a certificate, an
acknowledgement; at the survivor a staged copy, its state, then the same
records written a second time. Under the survivor's writer, installing the
records themselves is about a tenth of the time.

On AWS a fold moved 300 to 500 zones a second. There a durable commit costs
about 6 ms (EBS; the write p50 was 8 ms), and a lot needs four. The lot size
adapts to the 40 ms pause; with such commits the model below puts it at 16
zones, and the commits become the main cost. The lot sizes of that run were
not recorded.

## The unit

A **unit** is a delegable zone: an address prefix inside the vnode's cell
whose content fits a byte budget. `HandoffGrainBytes` already finds one by
reading row metadata in address order until the budget is full. The budget is
not a constant: it follows the pause its last units caused, as the grain
budget does today (goal 100 ms). The fixed bound of 512 zones goes.

A unit is transferred whole. Its zones have no state of their own.

## The transfer of one unit

S is the cold vnode, T its sibling.

| Step | Where | Durable commits | What happens |
| --- | --- | ---: | --- |
| carve | S | 1 | The right of the piece is partitioned; the unit is pinned for T. The rest stays writable at S. No zone is listed. |
| admit | T | 1 | T reserves the unit's bytes against its capacity and answers with a ticket and a credit. |
| copy | S → T | 0 | S reads the unit on a pinned snapshot, in address order, and streams the stored rows: records, receipts, zone sequences. Both ends fold each zone's seal into one digest. T keeps the rows in a spool outside its store. |
| freeze | S | 1 | The unit refuses writes. S compares each zone's sequence with the one it copied; what moved or was born since is the delta. |
| seal and emit | S | 1 | The cession takes the digest and the barrier, and the right leaves S. |
| install | T | 1 | One message carries the delta and the cession. T applies the delta to its spool, checks the digest, then writes the rows, installs the right and takes the reads, in one commit. |
| complete | S | 1 | S closes the transfer; the writes that waited go to T. Its rows are collected later, as today. |

Six commits a unit of a thousand zones or more, against four for 16 to 120
zones. The certificate is the cession of a region, the one a grain ends with
today: other vnodes route with what they already understand.

A unit is frozen only after it is copied, and only if its delta is small. A
unit that took writes beyond the fold's heat budget is not frozen: the fold
is dirty and stops there, between two units. Today it can stop only between
two pieces, and a cold vnode often has one.

## Concurrency

- **Copies overlap the cutover.** The carve, admit and copy of the next units
  run while one unit is frozen and installed. The copy takes no writer lock on
  either side.
- **One unit frozen at a time** per fold. The survivor has one writer; two
  frozen units would only make both pauses longer.
- **The survivor grants credit.** Each admit answers how many more bytes T
  accepts in its spool. S opens as many copies as that credit and its own copy
  budget allow. No number of lanes is configured.
- **Folds of different pairs** stay independent, as today.

The model below needs two copies in flight to keep one core of each side busy.

## What stays peer to peer

- S alone chooses the unit, freezes it and proves it. T alone admits it and
  sets the credit. No third vnode, no view of the fleet, no coordinator.
- One writer at any instant: S until the freeze, none during the pause, T
  from its install. The right leaves S in a durable commit before T uses it.
- Reads never stop: S answers until T's install, T afterwards.
- A unit's boundary is its address prefix, carried by the cession. Anyone can
  check a write against it without knowing the zones inside.

## Failures

| When | What is left | Recovery |
| --- | --- | --- |
| S stops before the freeze | The unit is still S's and writable | S copies the unit again; T's spool is dropped with the ticket |
| T stops before its install | S holds the frozen unit | S sends the unit in full with the install |
| S stops after the emit | The cession is durable at S | S resumes at the install, as `finishIssued` does |
| The install's answer is lost | T owns the unit | The install is repeated; T answers that the ticket is closed |

No copy cursor is durable. A unit is small enough to be sent again.

## What the model predicts

`fold_rate.py` adds the measured costs: CPU per zone, plus the commits of a
piece divided by its zones. It reproduces the local rates (1 735 against 1 760
zones/s; 2 614 against 2 580 with two in flight) and the AWS rate (380, for
300 to 500 measured) with two fitted values: 6 ms a commit, and CPU work
twice slower where six vnodes fold on one machine.

| | Zones per piece | Pause of writes | Zones per second, one fold |
| --- | ---: | ---: | ---: |
| AWS, lots | 16 | 21 ms | 380 |
| AWS, units, one copy in flight | 1 024 | 71 ms | 2 600 |
| AWS, units, two copies in flight | 1 024 | 71 ms | 5 200 |

For the fleet of 2026-11-29 (198 vnodes, 4 million items) the model gives a
contraction of 23 minutes today, for 20 min 49 s measured, and about 10
minutes with units. Then the cool windows are the floor: four rounds of two
minutes, 8.3 minutes with folds that cost nothing.

The unit costs are a projection: twice the measured floor, plus today's wire
cost. Only a prototype will tell.

## What this does not decide

- **The volume copied.** A contraction still copies about 1.7 times the
  corpus. Units make each copy cheaper, not rarer.
- **Hot handoffs.** A unit copied, caught up, then frozen is the usual live
  migration. It could replace the flip of zones lot by lot, and its code.
  Cold folds first: they have no writer to disturb.
- **The cool window after a fold.** It becomes most of a contraction.
- **Bulk segments.** `zonelog.Bulk` writes a segment outside the writer, but
  for one collection zone; a unit is an address prefix across collections.
- **More lots in flight on AWS.** Where commits dominate, the model says two
  lots in flight double the rate of today's folds. It is one setting
  (`FlipUnitsInFlight`), measured without gain locally and never on AWS.

## Order of work

1. Storage: read a unit on a snapshot with its digest; the digest equals the
   region digest of today's zone seals.
2. Storage: install a spooled unit in one commit; content, receipts and
   sequences equal the source's, and the zones are writable.
3. Storage: freeze first, then the delta by sequence; a write and a zone born
   during the copy are both carried.
4. Mesh: the cold piece moved unit by unit, with the survivor's credit; a
   stop at every step resumes.
5. One local fold measured against the table above, then one AWS replay.
