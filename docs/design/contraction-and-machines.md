# Contraction after a load and the machines it frees

**Status: the donor rule is on this branch and tested locally; nothing here ran
on AWS. The simulation is fitted to one run. Depth of contraction, packing and
the survivor's machine resources are open.** Code: `internal/mesh/cold.go`
(`shouldDonate`, `coldUsage`), `internal/storage/routing.go` (`VNodesOn`),
`ops/experiment/sizing/contraction.py`,
`ops/experiment/cmd/experiment/contraction.go`.

Growth is guided by machines: [placement](placement-and-resources.md) chooses
where a new vnode goes from each machine's resources. Shrinking was not. A cool
vnode folds into its sibling, and the smaller of the pair gives. Nothing asks
which machine that empties.

## What the run of 2026-11-29 measured

A 32k mixed load left 198 vnodes on 32 machines. After the audit the folds were
released (`aws-rem161-32k-1129-154404`):

| Measure | Result |
| --- | ---: |
| vnodes | 198 → 18 |
| folds | 180, none aborted |
| items copied | 6 744 775, 1.69 times the corpus |
| time to rest | 20 min 49 s |

The fleet came to rest and kept every item. The run did not record how many
machines the 18 survivors occupy.

## What the geometry fixes

A vnode's cell is the set of addresses nearer to it than to any other vnode.
When it retires, its addresses go to the nearest one left: its sibling. A fold
cannot choose its pair. It follows that:

- each level of folds halves the vnodes and copies about half the corpus;
- going from `n` vnodes to `m` costs about `log2(n/m) / 2` corpus copies,
  whatever the policy. For 198 → 18 that is 1.73; the run measured 1.69.

Two choices remain: which side of a pair gives, and how deep to contract.

## Which side gives

A machine is freed only when its last vnode leaves. The side that gives is
therefore the fold's one lever on machines.

`ops/experiment/sizing/contraction.py` grows a fleet as the ramp does (the
largest vnode splits, the new half goes to the remote machine holding the
fewest items), then folds it round by round, a survivor waiting one window
before it folds again. Founder spread, split spread and fold bound are fitted
so that today's rule reproduces the run: 17.1 vnodes and 1.71 corpus copied.
Mean of 300 fleets of 198 vnodes on 32 machines:

| Rule | vnodes | machines | corpus copied |
| --- | ---: | ---: | ---: |
| the smaller vnode gives (before) | 17.1 | 13.3 | 1.71 |
| the vnode of the emptier machine gives | 17.1 | 6.2 | 1.74 |
| the same, only where it brings a machine nearer empty | 30.5 | 9.2 | 1.46 |

The second rule ends with the same vnodes and almost the same copies, on half
the machines. It is the rule now in `shouldDonate`: capacity decides first, as
before; then the vnode whose machine runs fewer vnodes gives; sizes break the
tie. Each vnode counts the vnodes of its own machine in its own view and sends
the count with its usage, so both sides of a pair compare the same two numbers.
A peer that sends no count falls back to sizes.

The third rule copies less but keeps more vnodes, and needs a threshold. It is
not implemented.

## How deep to contract

With today's rule, round by round:

| Round | vnodes | machines | corpus copied |
| ---: | ---: | ---: | ---: |
| 1 | 105.9 | 31.6 | 0.44 |
| 2 | 56.4 | 27.9 | 0.88 |
| 3 | 29.9 | 20.3 | 1.32 |
| 4 | 17.1 | 13.3 | 1.71 |

The first two rounds copy 0.88 corpus and free four machines. A load that
returns during them finds the copies done and nothing saved. This argues for a
contraction that starts later or stops when it no longer frees a machine. No
rule for that is chosen here.

## Packing

Folds cannot move a vnode to another machine, so the survivors stay spread.
Moving whole vnodes into free slots afterwards (five slots a machine) would
end on 3.5 machines for 1.91 corpus copied in total, against 4.0 machines and
2.27 after today's rule. A move does not exist in the protocol: it would be a
join on the target machine followed by a fold. It is not implemented.

## Open points

1. **The machine count of the survivors is not measured.** The contraction log
   now reports it; the next run gives the first real number.
2. **The survivor's machine is not asked for headroom.** Admission compares
   bytes with the survivor's capacity. A machine made hot by its other vnodes
   still receives folds. Growth checks CPU, memory and disk; shrinking should.
3. **Survivors gather on the fuller machines.** When the load returns, those
   machines split first. The cost of that return is not modelled.
4. **Depth.** See above: the rule for when a contraction stops is open.
5. **The count walks the view.** `VNodesOn` reads every member once per fold
   attempt and per usage request. It is cheap at hundreds of vnodes and should
   become a counter kept with the view before tens of thousands.
6. **One run.** The model's three fitted parameters come from a single fleet
   and a uniform load.
