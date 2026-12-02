# Elasticity as coded

State on 2026-12-02 (`main` at `9e466cb`). This page says what the code does
today and how it is switched on. The reasoning, the runs and the model behind
each mechanism are in the journal, `elasticity-from-first-principles.md`
(section numbers below). A mechanism marked *opt-in* is off when its setting is
left at its default: the bare binaries do not run the configuration measured on
AWS, the run scripts (`ops/experiment/aws/run.sh`) set it.

## A vnode asks for help

| Mechanism | What it does | Setting (node JSON) | Default | Journal |
|---|---|---|---|---|
| Write threshold | a vnode whose write demand passes its threshold asks to split | `scaling.writes_per_vnode` | 70 % of `limits.writes_per_second` | 19 |
| SPLIT-SPREAD-1 | each vnode's threshold is drawn in `[w, (1+s)w]` from its name, so equal vnodes do not split in one wave | `scaling.writes_spread` | 0 (off) | 18 |
| CPU and items | the same request on CPU or items | `scaling.cpu_target_pct`, `scaling.items_per_vnode`, `scaling.resource_signals` | items only when `resource_signals` is false | 13 |
| SCALE-1 | a vnode keeps asking until a vnode near its target is active | — | on | — |
| Copy pacing | a machine above its CPU target slows its copies; off lets a hot donor finish them | `scaling.copy_pacing` | on | 12, 13 |

## The provisioner places the receiver

Flags of `cmd/provisioner`.

| Mechanism | What it does | Flag | Default | Journal |
|---|---|---|---|---|
| Placement | an empty machine first, then another machine the split relieves, the donor's own machine last | — | on | 15 |
| HOST-RELIEF-1/2 | one decision per hot machine; with a target, it prepares at once the receivers its excess needs | `-hostReliefTarget` | 0 (one relief per machine at a time) | 13, 15, 20 |
| RELIEF-LOAD-1 | judge a split's relief by CPU rather than items | `-reliefByLoad` | false | 15 |
| CTRL-HOST-1 | the control-plane machine receives no vnode and sheds its own first | `-controlMachine` | "" (off) | 21 |
| Opposite copies | a placement does not send a copy back to the machine a comparable copy comes from | — | on | — |

## Machines are booted

Four rules feed one boot allowance (`bootEnvLocked`); the largest wins.

| Rule | What it counts | Flag | Default | Journal |
|---|---|---|---|---|
| Ready reserve | receivers ready for the fleet's CPU above 30 % | `-readyReservePct` | 15 | — |
| CPU forecast | machines the projected fleet CPU needs | `-bootCPUTarget` | 0 (off) | 17, 19 |
| BOOT-WAIT-1 | one machine per source lane left waiting for a receiver | `-bootPerWaiter` | false | 15, 18 |
| SPARE-1 | empty machines kept booted ahead of the requests; an empty machine counts only if it can receive | `-spareMachines` | 0 (off) | 15, 18 |

Pacing: `-apiCooldown` (2 s between launches fleet-wide), `-requesterCooldown`
(3 min between two scale-ups asked by one vnode), `-spawnMax`.

## Copies

| Mechanism | What it does | Setting | Default | Journal |
|---|---|---|---|---|
| HOST-COPY-1 | the vnodes of a host share a copy budget (a file lock per slot) | `limits.copy_budget_directory`, `limits.copy_slots` | no budget; slots = a quarter of the cores | — |
| RECV-LANES-1 | warm receiver preloads a host runs at once | `limits.receiver_slots` | 1 | 18 |
| GRAIN-1 | a handoff moves prefixes of at most a zone count and a byte budget | — | on | — |

## Contraction

| Mechanism | What it does | Setting | Default |
|---|---|---|---|
| COLD-2 | cool vnode pairs fold | `compaction` | on |
| UNIT-1 | a cold fold moves its rights unit by unit (`cold-fold-by-unit.md`) | — | on with COLD-2 |

## Summaries under load

| Mechanism | What it does | Journal |
|---|---|---|
| CHILD-CACHE-1 | each segment's part of a zone's children is cached | — |
| ONLY-1 | a child's exact location is settled from its first or last record | — |
| SUM-WIRE-1 | summary polls answer in a binary page (IXS1); JSON stays for older peers | — |
| SUM-POLL-1 | a poll asks only the boundaries changed since the previous one; one in eight is full | 22 |
| Startup recheck | after a routing change, the update job runs within a second instead of the next maintenance period, so local summary reads are not refused for up to 15 s | — |

## Specified, not coded

- **The rule of section 4** (peer-to-peer shedding on projected CPU, writes
  before items, relay, admission): validated in the model only.
- **BIRTH-1** (section 16): new zones are born at the receiver. The model holds
  1 000 000 writes/s with it; the grants and their recovery are specified, the
  invariants still have to go through the model checker.
