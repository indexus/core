"""Elasticity from first principles, with the contention measured on AWS.

    python3 ops/experiment/sizing/elastic.py campaign   # every table of the design note
    python3 ops/experiment/sizing/elastic.py run --policy peer --profile double90 --to 64000

One step is one second. Writes are uniform over the address space; every
write adds an item. The address space is cut into ranges; a range is the unit
a transfer moves. A machine has CORES cores and runs its ranges' writes, its
copies out and its copies in on them. What the model adds to scale_out.py is
what the runs of 2026-11-30 showed and that model left out:

- processor sharing: when a machine asks more CPU than it has, writes AND
  copies get the same fraction of what they asked. A hot donor copies slowly
  exactly when it most needs to give (the relief of 250 zones/s seen on the
  founders against 3 000 unloaded);
- a transfer moves items, not a share: its length grows with the data, so a
  range that waits gets longer to move;
- unserved writes wait at the clients (backlog) and are served later; the
  latency is the backlog in seconds of load;
- the receiver is a machine too: its CPU bounds the copy in.

Measured on aws-rem85-simple16k-1130-214914 and aws-rem85-final-1130-132532
(per-vnode samples, 25 000 of them): 4 cores per machine; 0.6 ms of CPU per
write at load (0.43 to 0.74 at the median by rate band); a transfer out costs
the donor about 0.5 core; a joining receiver 0.1 core at the median, 0.45 at
p90; a machine is usable 20 to 21 s after its launch; a fold moved 3 660
zones/s unloaded; the founders were relieved at about 250 zones/s while their
host was at 96 to 100 % CPU. The latency the bench calls a breakdown is a
backlog above 2 s.
"""
import argparse
import math
import random
from dataclasses import dataclass, field

CORES = 4.0
BASE = 0.3               # cores a machine burns with no write (agent, gossip, compaction)
WRITE_CPU = 0.0006       # cores per write/s
WRITER_CAP = 2500        # writes/s one vnode writer serves (0.4 ms a write when its host is free)
COPY_RATE = 3000         # items/s one transfer moves when both ends are free
COPY_DONOR = 0.5         # cores a full-speed transfer costs the donor
COPY_RECV = 0.3          # cores it costs the receiver
COPY_FIXED = 0.0         # cores an active outgoing lane costs its donor whatever it moves (freeze,
#                          install, ack, empty passes); fitted on 2026-12-02
CONTROL = 0.0            # cores the control plane (provisioner, bootstrap) burns on machine 0 at 40 machines,
#                          in proportion to the fleet
SETUP = 1.0              # seconds of a transfer that move nothing: offer, accept, install
BOOT = 20.0              # seconds from a launch to a machine that receives
BREAK = 2.0              # backlog, in seconds of load, the bench calls a breakdown
TARGET = 0.60            # utilisation a placement aims at
CRITICAL = 0.95          # graded: a donor at this CPU lets rights move before the copy ends
HIGH = 0.70              # projected utilisation above which a machine sheds
READS = 0.25             # reads per write in the bench
READ_CPU = 0.0003        # cores per read/s
FLOOR = 0.1              # slack copies never run slower than this share of their speed
# Fitted on aws-rem85-l50-unpaced-1201-131843 and its control (linear, +50 writes/s a second):
# a host saturates near 3 600 to 4 200 writes/s with a copy running, and a copy under load
# moves about 1 000 items/s (3 660 unloaded). With these, main-vnode gives 16 hosts, 49 vnodes,
# skew 3.0 and 31 % of the space on two hosts at 20 000 (run: 21, 74, 3.3, 33 %) and breaks
# paced at 22 800 (run: 21 650).
L50 = dict(WRITE_CPU=0.00075, COPY_RATE=1000)
VNODE_L50 = dict(slots=4, vsplit=400)
# Fitted on aws-rem85-shed-*-1201-152047 (provisioner of 6b314c1): a host saturates near
# 3 500 writes/s, a lane moves 640 zones/s per vnode at 50-60 % CPU and 60-150 at 100 %,
# a receiver takes about an eighth of its donor's cell. With these, 'prov' gives 153-162
# vnodes, 31-37 % of the writes on two hosts and the hottest host at 4 000-4 400 writes/s
# at 20 000 (run: 157, 37 %, 3 850), and stops at 19 000-22 000 (runs: 13 900, 22 850).
PROV_1520 = dict(WRITE_CPU=0.001, COPY_RATE=700, COLLAPSE=True, CHASE=True)
# the runs of 2026-12-02 (rem85-steady): copies keep a donor busy whatever they move, the control
# plane loads machine 0, the bench ran HOST-RELIEF-2 at 60 % (fit; 50 % configured) with writes first
STEADY_1202 = dict(PROV_1520, COPY_FIXED=1.0, CONTROL=2.5)
STEADY_1202_POLICY = dict(admission=True, copy='slack', host_relief=0.6)
CHASE = False            # lots: writes into the grains not moved yet are copied too (measured 15:20)
COLLAPSE = False         # copies slow down with the donor's CPU, as measured on 2026-12-01 15:20
SEAT_CPU = 0.60          # prov: a machine takes a receiver while cpu + 12 % stays under this
READY = 0.15             # vnode: share of slots main keeps free (READY_RESERVE_PCT)
GOSSIP = 2.0             # seconds between two looks at the peers; what a peer says is that old


def profile(name, top):
    """Offered writes per second at second t, and how long the run lasts."""
    start = 2000
    if name.startswith('bench'):            # the bench: 45 s plateau then a 45 s ramp to the double
        period = int(name[5:] or 90)
        half = period / 2

        def f(t):
            step, into = divmod(t, period)
            low = start * 2 ** step
            if low >= top:
                return top
            return min(top, low + low * max(0.0, into - half) / half)
        return f, period * (math.log2(top / start) + 2)
    if name.startswith('double'):           # a smooth exponential that doubles every N seconds
        period = int(name[6:])
        return (lambda t: min(top, start * 2 ** (t / period))), period * (math.log2(top / start) + 2)
    if name.startswith('slope'):            # + N writes/s every second from start, then hold
        slope = float(name[5:])
        return (lambda t: min(top, start + slope * t)), (top - start) / slope + 180
    if name.startswith('linear'):           # from start to top in N seconds, then hold
        span = int(name[6:])
        return (lambda t: min(top, start + (top - start) * t / span)), span * 1.3 + 120
    raise ValueError(name)


@dataclass(eq=False)
class Range:
    lo: float
    hi: float
    items: float
    owner: object = None      # the machine that takes its writes
    moving: object = None     # the transfer that carries it, if any

    @property
    def width(self):
        return self.hi - self.lo


@dataclass(eq=False)
class Transfer:
    ranges: list
    donor: object
    receiver: object
    left: float               # items still to copy
    setup: float = SETUP
    began: float = 0.0
    done: float = 0.0         # lots: share of the ranges whose rights already moved
    width: float = 0.0
    mode: str = 'right'       # right, pre or lots; graded starts pre and may escalate to right
    level: int = 0            # graded: 0 copy then cut over, 2 rights first (escalated)


@dataclass(eq=False)
class Machine:
    id: int
    ready: float              # second it can take writes and transfers
    ranges: list = field(default_factory=list)
    out: list = field(default_factory=list)
    into: list = field(default_factory=list)
    seen: float = 0.0         # utilisation its peers last heard
    rate: float = 0.0         # writes/s offered to its ranges
    trend: float = 0.0        # smoothed d ln(writes per unit of address)/dt
    density: float = 0.0
    booted: int = 0           # machines this one launched that are not ready yet
    cpu: float = 0.0
    held: float = 0.0         # writes/s it refused last second (admission)
    wait: float = 0.0         # writes of its ranges waiting at the clients

    def width(self):
        w = sum(r.width for r in self.ranges)
        # lots: the rights of a range follow its copy grain by grain
        w -= sum(x.done * x.width for x in self.out)
        w += sum(x.done * x.width for x in self.into)
        return w


@dataclass
class Policy:
    name: str
    transfer: str = 'right'   # right: writes move first, items follow; pre: copy then cut over; lots: writes follow the copy
    lanes: int = 1            # transfers out at once per machine
    lanes_in: int = 1         # transfers in at once per machine
    anticipate: bool = True   # project the load over the lead time
    balance: float = 0.25     # shed to a peer this much cooler even under HIGH (0: never)
    admission: bool = True    # refuse writes beyond capacity so copies keep their CPU
    max_items: float = 2e6    # most items one transfer carries
    split_items: float = 1e6  # a range above this splits in two
    initial_ranges: int = 4   # ranges per machine at the start
    placements: float = 0.0   # seconds between two placements fleet-wide (0: none, peers)
    pace: float = 1.0         # copy speed factor on a donor over HIGH (main paces hot donors)
    boot: str = 'pool'        # pool: peers sum their excess; ask: one machine per ask
    relay: bool = True        # a range still being copied in may be passed on
    carve: bool = True        # a donor may cut a range to give exactly what it needs
    min_width: float = 1 / 4096  # no range narrower than this
    owe: float = 1e12         # right: items a donor may still owe in copies and keep handing writes
    split: str = 'peer'       # peer: machines shed (section 4); vnode: main's per-vnode split
    slots: int = 4            # vnode: vnodes a host can carry
    cap: int = 10 ** 6        # prov: most machines
    piece: float = 0.5        # prov: share of a vnode's cell a receiver takes
    relief: str = 'load'      # prov: items (6b314c1: receiver items + half of the vnode's under the donor's) or load
    one_child: bool = False   # prov: a vnode asks again only once its last child has its data
    boots: str = 'one'        # prov: one at a time (bootWave), one per request left without a seat (waiters),
    #                           or the fleet the measured writes need over the lead time (demand)
    aging: bool = False       # prov: hottest first, then the longest waiting
    seat_joins: int = 1       # prov: receivers a machine may take at once while its CPU allows
    pack: bool = False        # prov: an existing machine with headroom before an empty one
    spare: int = 0            # prov: empty machines kept booted ahead of the asks
    look_further: int = 10 ** 6  # prov: after this many refusals, any admissible machine will do
    seat_active: bool = False  # prov: a receiver waiting for its donor's lane does not hold its machine
    jit: bool = False         # prov: a receiver starts only when its donor's lane is free
    hot_first: bool = False   # prov: the hottest machine is served first
    host_trigger: bool = False  # prov: only a machine above TARGET asks, sized to its excess
    trig: float = 0.0         # prov, host_trigger: CPU over which a machine asks (0: TARGET)
    trig_to: float = 0.0      # prov, host_trigger: CPU its asks bring it back to (0: the trigger)
    trig_seen: bool = False   # prov, host_trigger: judge by the projected CPU (writes over the lead, copies)
    jitter: float = 0.0       # prov: a vnode splits over vsplit times 1 to 1+jitter, its own draw
    join_rule: str = 'seat'   # prov: 'seat' (cpu + 12 % a join under SEAT_CPU) or 'code' (admitsConcurrentReceiver:
    #                           cpu under 30 % and cpu + 12.5 % a join, the new one included, under 50 %)
    join_reuse: float = 0.30  # prov, join_rule 'code': CPU under which a machine takes concurrent receivers
    join_max: float = 0.50    # prov, join_rule 'code': CPU its joins may reserve up to, the new one included
    split_gate: float = 0.0   # prov: a vnode over vsplit splits only while its host's CPU, projected over
    #                           the lead by its last 15 s, is over this (0: always); SPLIT-HOST-1
    split_ceiling: float = 0.0  # prov, split_gate: writes/s over which a vnode splits whatever its host
    resplit: bool = False     # prov, births: a vnode still copying in may split again; the piece's
    #                           zones not copied yet are copied from their writer to the new receiver
    host_relief: float = 0.0  # prov: HOST-RELIEF-2, a machine over this CPU also asks pieces of its
    #                           largest vnodes, as many as its excess needs (at most 8), whatever vsplit
    relief_writes: bool = False  # prov, host_relief: judge a machine by the CPU of its writes, not of its copies
    control_host: bool = False  # prov: machine 0 keeps the control plane only: it never receives, and sheds
    #                             every vnode it holds, the largest first
    seat_load: bool = False   # prov: a receiver counts the writes it inherits (births hand them at once)
    queue: int = 10 ** 6      # prov: transfers a donor may have placed beyond its lanes
    spare_rate: bool = False  # prov: a spare is booted only while none is on its way
    fc_writes: bool = False   # prov, boots 'linear': forecast the CPU of the writes, not of the copies
    fc_target: float = 0.0    # prov, boots 'linear': fleet CPU target (0: TARGET)
    vsplit: float = 830       # vnode: writes/s over which a vnode splits (half a core at 0.6 ms)
    copy: str = 'first'       # first: copies keep their CPU; slack: writes first, copies take what is left
    count_copies: bool = True  # a machine's load includes the copies it runs
    vnodes: int = 4           # vnodes (serial writers) per machine
    seed: int = 1


POLICIES = {
    # main as of 409252f, as the runs of 2026-11-30 used it
    'main': Policy('main', transfer='lots', anticipate=False, balance=0, admission=False,
                   placements=2.0, pace=0.1, boot='ask', max_items=5e5, vnodes=2),
    # the same mechanics with the CPU reserved for copies
    'main+admission': Policy('main+admission', transfer='lots', anticipate=False, balance=0,
                             admission=True, placements=2.0, pace=0.1, boot='ask', max_items=5e5, vnodes=2),
    # peers, pre-copy (UNIT-1 with catch-up): writes stay on the donor until the cut-over
    'peer-pre': Policy('peer-pre', transfer='pre'),
    # peers, writes first: the receiver takes the writes of the range at once
    'peer': Policy('peer'),
    'peer-noadmission': Policy('peer-noadmission', admission=False),
    'peer-reactive': Policy('peer-reactive', anticipate=False, balance=0),
    'peer-2lanes': Policy('peer-2lanes', lanes=2, lanes_in=2),
    # levels: copy then cut over while it can end in time, rights first when it cannot,
    # admission when even that is not enough
    # main as of 9be6f974 in the linear runs of 2026-12-01: 2 hosts, 4 founders, 4 slots a host
    'main-vnode': Policy('main-vnode', split='vnode', transfer='lots', anticipate=False, balance=0,
                         admission=False, pace=0.1, initial_ranges=2, vnodes=4, max_items=1e12),
    'main-vnode-unpaced': Policy('main-vnode-unpaced', split='vnode', transfer='lots', anticipate=False,
                                 balance=0, admission=False, pace=1.0, initial_ranges=2, vnodes=4,
                                 max_items=1e12),
    # machines shed (section 4) but rights move grain by grain behind the copy:
    # every zone a receiver serves is complete
    'peer-lots': Policy('peer-lots', transfer='lots', max_items=2e4),
    # the provisioner of 6b314c1, as the runs of 2026-12-01 15:20 used it
    'prov': Policy('prov', split='prov', transfer='lots', anticipate=False, balance=0, admission=False,
                   pace=1.0, initial_ranges=2, vnodes=8, slots=8, vsplit=50, placements=2.0, cap=40,
                   max_items=1e12, piece=0.5, relief='items'),
    # the same provisioner, every request placed at once and the hottest machine first
    'prov-hot': Policy('prov-hot', split='prov', transfer='lots', anticipate=False, balance=0, admission=False,
                       pace=1.0, initial_ranges=2, vnodes=8, slots=8, vsplit=50, placements=0, cap=40,
                       max_items=1e12, hot_first=True, piece=0.5, relief='items'),
    # what is coded on claude/host-shed: no pause, hottest first, relief by load
    # (RELIEF-LOAD-1), a machine per waiting lane (BOOT-WAIT-1), two spare machines
    # (SPARE-1); copies still first
    'prov-fixed': Policy('prov-fixed', split='prov', transfer='lots', anticipate=False, balance=0,
                         admission=False, pace=1.0, initial_ranges=2, vnodes=8, slots=8, vsplit=50,
                         placements=0, cap=40, max_items=1e12, hot_first=True, aging=True, piece=0.5,
                         relief='load', boots='waiters', spare=2),
    # and new zones born at the receiver from the cut-over (BIRTH-1, not coded): under inserts,
    # every new write of the half lands on the child at once; existing zones move with their past
    'prov-births': Policy('prov-births', split='prov', transfer='right', anticipate=False, balance=0,
                          admission=False, pace=1.0, initial_ranges=2, vnodes=8, slots=8, vsplit=50,
                          placements=0, cap=40, max_items=1e12, hot_first=True, aging=True, piece=0.5,
                          relief='load', boots='waiters', spare=2),
    # lean: only a machine over TARGET asks, sized to its excess; boots from the CPU forecast;
    # two spare machines; new zones born at the receiver (BIRTH-1). Run with TARGET 0.5.
    'prov-lean': Policy('prov-lean', split='prov', transfer='right', anticipate=False, balance=0,
                        admission=False, pace=1.0, initial_ranges=2, vnodes=8, slots=8, vsplit=50,
                        placements=0, cap=40, max_items=1e12, hot_first=True, aging=True, piece=0.5,
                        relief='load', boots='cpu', spare=2, host_trigger=True, pack=True),
    # copies still first, fleet held to the load (section 18): each vnode splits over its own
    # threshold drawn in [100, 200] writes/s (SPLIT-SPREAD-1), two copies out of a host
    # (COPY_SLOTS=2), two warm preloads into one (RECV-LANES-1), concurrent receivers by the
    # coded rule, one spare machine
    'prov-steady': Policy('prov-steady', split='prov', transfer='lots', anticipate=False, balance=0,
                          admission=False, pace=1.0, initial_ranges=2, vnodes=8, slots=8, vsplit=100,
                          jitter=1.0, placements=0, cap=40, max_items=1e12, hot_first=True, aging=True,
                          piece=0.5, relief='load', boots='waiters', spare=1, lanes=2, lanes_in=2,
                          seat_joins=4, join_rule='code'),
    'graded': Policy('graded', transfer='graded', max_items=1e5),
}


class Sim:
    def __init__(self, policy, load, machines=2, seed=None, trace=False):
        self.p = policy
        self.load = load
        self.rng = random.Random(policy.seed if seed is None else seed)
        self.t = 0.0
        self.machines = []
        self.next_id = 0
        self.transfers = []
        self.backlog = 0.0
        self.worst = 0.0
        self.broke = None
        self.moved = 0.0
        self.items = 0.0
        self.count = 0
        self.next_placement = 0.0
        self.trace = trace
        self.waits = []
        self.blocked = {}
        self.trace_prov = None
        self.refused = 0          # prov: requests left without a seat
        self.wave, self.wave_raised = 1, 0.0
        self.forecast = None                # boots 'linear': (at, work, projected), as cpuBootForecast
        self.early_wait = 0       # prov: most refusals before a seat while the fleet could still grow
        self.worst_wait = 0       # prov: most refusals a request had before its seat
        self.marks = (8000, 16000, 20000, 30000, 48000, 63000)
        self.snaps = {}
        self.escalated = 0
        self.degraded = 0.0       # writes acked on a range whose items are not all there
        self.written = 0.0         # why hot machines did not shed, per reason (diagnostics)
        self.debt = 0.0
        n = machines * policy.initial_ranges
        for i in range(machines):
            m = self.spawn(0.0)
            for j in range(policy.initial_ranges):
                k = i * policy.initial_ranges + j
                r = Range(k / n, (k + 1) / n, 0.0, m)
                m.ranges.append(r)
        self.ranges = [r for m in self.machines for r in m.ranges]

    def spawn(self, ready):
        m = Machine(self.next_id, ready)
        self.next_id += 1
        self.machines.append(m)
        return m

    # -- one second ---------------------------------------------------------
    def step(self):
        p, t = self.p, self.t
        offered = self.load(t)
        live = [m for m in self.machines if m.ready <= t]
        # demand of each machine: base, writes of its ranges, copies at full speed
        want = {}
        for m in live:
            w = offered * m.width()
            # the growth a machine sees: writes per unit of address space, whatever it owns
            density = offered
            if m.density:
                m.trend = 0.9 * m.trend + 0.1 * (math.log(density) - math.log(m.density))
            m.density = density
            m.rate = w
        for m in live:
            # the writes it refused wait at the clients and come back to it
            w = m.rate + m.wait
            copy_out = sum(self.copy_speed(x) / COPY_RATE * COPY_DONOR
                           + (COPY_FIXED if x.setup <= 0 and self.active(x) else 0.0) for x in m.out)
            copy_in = sum(self.copy_speed(x) / COPY_RATE * COPY_RECV for x in m.into)
            want[m] = (w, copy_out, copy_in)
        served_total = 0.0
        speed = {}
        for m in live:
            w, co, ci = want[m]
            base = BASE + (CONTROL * len(self.machines) / 40 if m.id == 0 else 0.0)
            cap_w = WRITER_CAP * p.vnodes
            # reads of items still owed to a receiver are forwarded to their donor
            fwd = sum(READS * self.load(self.t) * x.width * self.owed_share(x) for x in m.out)
            w_cpu = WRITE_CPU + READS * READ_CPU
            avail = CORES - base - fwd * READ_CPU
            copies = co + ci
            if p.admission and p.copy == 'first':
                # copies first, writes take what is left; the rest is refused and waits
                f_copy = min(1.0, max(avail, 0) / copies) if copies else 1.0
                served = min(w, max(0.0, avail - copies * f_copy) / w_cpu, cap_w)
            elif p.admission:
                # writes first; copies take the slack, never less than FLOOR of their speed
                floor = min(copies * FLOOR, max(avail, 0))
                served = min(w, max(0.0, avail - floor) / w_cpu, cap_w)
                f_copy = min(1.0, max(floor, avail - served * w_cpu) / copies) if copies else 1.0
            else:
                demand = base + fwd * READ_CPU + w * w_cpu + copies
                f = min(1.0, CORES / demand)
                served = min(w * f, cap_w)
                f_copy = f
            m.cpu = min(1.0, (base + fwd * READ_CPU + served * w_cpu + copies * f_copy) / CORES)
            m.held = w - served
            m.wait = w - served
            served_total += served
            speed[m] = f_copy
        self.backlog = sum(m.wait for m in self.machines)
        lat = self.backlog / max(offered, 1)
        self.worst = max(self.worst, lat)
        if lat > BREAK and self.broke is None:
            self.broke = t
        # items grow where writes land
        grew = served_total
        for r in self.ranges:
            r.items += grew * r.width
        self.items += grew
        self.advance(speed, offered)
        owed = sum(x.left for x in self.transfers if x.mode == 'right' and x.setup <= 0)
        for x in self.transfers:
            if x.mode == 'right' and x.setup <= 0 and x.left > 0:
                self.degraded += offered * x.width
        self.written += served_total
        self.debt = max(self.debt, owed / max(self.items, 1))
        self.split()
        if t % GOSSIP == 0:
            for m in self.machines:
                m.seen = self.projected(m)
            if p.split == 'vnode':
                self.decide_vnodes(offered)
            elif p.split == 'prov':
                self.decide_prov(offered)
            else:
                self.decide(offered)
        self.snapshot(offered, live)
        if self.trace and int(t) % 15 == 0:
            hot = max(live, key=lambda m: m.cpu)
            print(f"{t:6.0f}s offered {offered:8.0f} backlog {lat:6.2f}s machines {len(live):4d}"
                  f" (+{len(self.machines) - len(live)}) transfers {len(self.transfers):4d} hottest cpu {hot.cpu:.2f}")
        self.t += 1

    def copy_speed(self, x):
        """Items/s a transfer would move with both ends free, paced or not."""
        if x.setup > 0 or not self.active(x):
            return 0.0
        pace = self.p.pace if x.donor.seen > HIGH else 1.0
        if COLLAPSE:
            # measured 2026-12-01 15:20: a lane moves 640 zones/s per vnode at 50-60 % host CPU,
            # 60 to 150 at 100 %: fixed costs of a lot (freeze, install, ack) and empty passes
            pace *= min(1.0, max(0.1, (1.05 - x.donor.cpu) / 0.5))
        return COPY_RATE * pace

    def advance(self, speed, offered):
        p = self.p
        for x in list(self.transfers):
            if x.setup > 0:
                x.setup -= 1
                if x.setup <= 0 and x.mode == 'right':
                    self.hand(x, x.ranges)          # writes move once the receiver installed the ranges
                continue
            f = min(speed.get(x.donor, 1.0), speed.get(x.receiver, 1.0))
            rate = self.copy_speed(x) * f
            moved = min(rate, x.left)
            x.left -= moved
            self.moved += moved
            width = sum(r.width for r in x.ranges)
            if x.mode == 'pre':
                # writes on the donor during the copy must be copied again (catch-up rounds)
                x.left += offered * width * (moved / max(rate, 1e-9)) if rate else offered * width
            elif x.mode == 'lots':
                # rights move grain by grain: the receiver takes writes as the copy goes;
                # what is written meanwhile where the grains have not moved yet is to copy too
                if CHASE:
                    x.left += offered * width * (1 - x.done)
                total = sum(r.items for r in x.ranges) or 1.0
                x.done = min(1.0, max(x.done, 1 - x.left / total))
            if x.left <= max(1.0, 0.0):
                if x.mode != 'right':
                    self.hand(x, x.ranges)
                self.finish(x)
            elif x.mode == 'pre' and p.transfer == 'graded' and self.escalate(x, rate, offered * width):
                # level 2: the donor cannot wait for the cut-over; the right moves now
                x.mode, x.level = 'right', 2
                self.escalated += 1
                self.hand(x, x.ranges)
            elif x.mode == 'pre' and x.left > 50 * COPY_RATE and self.t - x.began > 300:
                # pre-copy that never converges: freeze the writes for the rest
                self.hand(x, x.ranges)
                self.finish(x)

    def escalate(self, x, rate, inflow):
        """Graded: may the right of x move before its copy ends?

        Only when waiting costs more than the guarantee: the donor is critical
        (its CPU, writes and copies, is at CRITICAL) or the cut-over cannot come
        (the copy does not outrun the writes into the ranges, or it would end
        after the donor saturates).
        """
        d = x.donor
        if d.cpu >= CRITICAL or d.held > 0:
            return True
        net = rate - inflow
        if net <= 0:
            return self.t - x.began > 5            # it will never converge
        eta = x.left / net
        room = 1.0 - d.seen
        growth = max(d.trend, 1e-6)
        saturate = math.log(1 / max(d.seen, 1e-3)) / growth if room > 0 else 0.0
        return eta > saturate

    def active(self, x):
        """Copies wait their turn: lanes out on the donor, lanes in on the receiver."""
        return (x.donor.out.index(x) < self.p.lanes
                and x.receiver.into.index(x) < self.p.lanes_in)

    def owed_share(self, x):
        """Share of the transferred ranges' items the receiver does not hold yet."""
        if x.mode != 'right' or x.setup > 0:
            return 0.0
        total = sum(r.items for r in x.ranges) or 1.0
        return min(1.0, x.left / total)

    def owed(self, m):
        return sum(x.left for x in m.out)

    def hand(self, x, ranges):
        whole = sum(r.width for r in x.donor.ranges) or 1.0
        part = sum(r.width for r in ranges if r in x.donor.ranges) / whole
        x.receiver.wait += x.donor.wait * part     # the clients retry at the new owner
        x.donor.wait -= x.donor.wait * part
        for r in ranges:
            if r in x.donor.ranges:
                x.donor.ranges.remove(r)
                x.receiver.ranges.append(r)
                r.owner = x.receiver

    def finish(self, x):
        x.done = 0.0
        for r in x.ranges:
            r.moving = None
        x.donor.out.remove(x)
        x.receiver.into.remove(x)
        self.transfers.remove(x)
        self.waits.append(self.t - x.began)

    def cut(self, m, r, frac):
        """Cut r at frac of its width; return the first piece, both stay on m."""
        frac = min(0.9, max(0.1, frac))
        mid = r.lo + r.width * frac
        a = Range(r.lo, mid, r.items * frac, m)
        b = Range(mid, r.hi, r.items * (1 - frac), m)
        m.ranges.remove(r)
        m.ranges += [a, b]
        i = self.ranges.index(r)
        self.ranges[i:i + 1] = [a, b]
        if r.moving is not None:
            x = r.moving
            x.ranges[x.ranges.index(r):x.ranges.index(r) + 1] = [a, b]
            a.moving = b.moving = x
        return a

    def split(self):
        p = self.p
        for m in self.machines:
            for r in list(m.ranges):
                if r.items > p.split_items and r.moving is None:
                    mid = (r.lo + r.hi) / 2
                    a = Range(r.lo, mid, r.items / 2, m)
                    b = Range(mid, r.hi, r.items / 2, m)
                    m.ranges.remove(r)
                    m.ranges += [a, b]
                    i = self.ranges.index(r)
                    self.ranges[i:i + 1] = [a, b]

    # -- decisions, peer to peer -------------------------------------------
    def utilisation(self, m, rate=None):
        rate = m.rate if rate is None else rate
        return (BASE + rate * WRITE_CPU) / CORES

    def lead(self):
        return BOOT + SETUP + 10

    def promised(self, m):
        """Width whose writes m will carry once the transfers in setup land."""
        w = m.width()
        for x in m.into:
            if x.mode != 'right' or x.setup > 0:
                w += x.width * (1 - x.done)
        for x in m.out:
            if x.mode != 'right' or x.setup > 0:
                w -= x.width * (1 - x.done)
        return w

    def projected(self, m):
        rate = self.load(self.t) * self.promised(m)
        if self.p.anticipate and m.trend > 0:
            rate *= math.exp(min(m.trend, 0.05) * self.lead())
        # the copies it runs take CPU too: count what they cost at full speed
        copies = sum(COPY_DONOR for x in m.out if self.active(x)) + sum(
            COPY_RECV for x in m.into if self.active(x)) if self.p.count_copies else 0.0
        return (BASE + rate * (WRITE_CPU + READS * READ_CPU) + copies) / CORES

    def snapshot(self, offered, live):
        """Skew of the hosts (hottest over mean write rate) when the load crosses a mark."""
        for mark in self.marks:
            if offered >= mark and mark not in self.snaps and live:
                rates = [m.rate for m in live]
                mean = sum(rates) / len(rates)
                top2 = sorted((m.width() for m in live), reverse=True)[:2]
                self.snaps[mark] = dict(hosts=len(live), skew=round(max(rates) / max(mean, 1), 2),
                                        hottest=round(max(rates)), top2=round(sum(top2), 3),
                                        vnodes=sum(len(m.ranges) for m in live), t=self.t)

    def decide_vnodes(self, offered):
        """main as of 9be6f974: a vnode over its share splits in two; the child takes a free slot.

        The decision is the vnode's own: its writes against VSPLIT. Nothing bounds the load
        its host keeps. One split out of a host at a time; the child goes to a host with a
        free slot and fewer items per core than the donor's (the relief rule of Place). The
        fleet launches hosts to keep READY of its slots free.
        """
        p, t = self.p, self.t
        live = [m for m in self.machines if m.ready <= t]
        for m in sorted(live, key=lambda m: -m.rate):
            if m.out:
                continue
            hot = [r for r in m.ranges if r.moving is None and offered * r.width > p.vsplit
                   and r.width > p.min_width]
            if not hot:
                continue
            r = max(hot, key=lambda r: r.width)
            mine = sum(q.items for q in m.ranges)
            seats = [q for q in self.machines if q is not m
                     and len(q.ranges) + len(q.into) < p.slots
                     and sum(x.items for x in q.ranges) < mine]
            if not seats:
                # the split asks a host; one launch per ask, as main's provisioner does
                if not any(x.ready > t and not x.into for x in self.machines):
                    self.launch(m, 1)
                continue
            q = min(seats, key=lambda q: (q.ready > t, sum(x.items for x in q.ranges)))
            a = self.cut(m, r, 0.5)
            x = Transfer([a], m, q, a.items, began=t, width=a.width, mode=p.transfer)
            a.moving = x
            m.out.append(x)
            q.into.append(x)
            self.transfers.append(x)
            self.count += 1
            if q.ready > t:
                x.setup += q.ready - t
        # keep READY of the slots free, counting hosts on their way
        slots = len(self.machines) * p.slots
        used = sum(len(m.ranges) + len(m.into) for m in self.machines)
        while slots - used < READY * slots:
            self.launch(None, 1)
            slots += p.slots

    def decide_prov(self, offered):
        """The provisioner of 6b314c1 (2026-12-01 15:20 runs), and the fixes tried on it.

        Every vnode over VSPLIT writes/s asks for a receiver; one placement fleet-wide
        every PLACEMENTS seconds, requests served in no particular order (hot_first: the
        hottest machine first). The receiver starts at once and holds its seat until its
        copy ends, though the copy waits for the donor's lane (jit: the receiver starts
        only when the lane is free). A machine with a receiver still joining takes no
        other; a machine above SEAT_CPU takes none. host_trigger: only a machine above
        TARGET may ask, sized to its excess. Up to CAP machines.
        """
        p, t = self.p, self.t
        live = [m for m in self.machines if m.ready <= t]
        asks = []
        if p.split_gate:
            for m in live:
                h = getattr(m, 'hist', None)
                if h is None:
                    h = m.hist = []
                h.append((t, m.cpu))
                while len(h) > 1 and h[1][0] <= t - 15:
                    h.pop(0)
        for m in live:
            if p.split_gate:
                t0, c0 = m.hist[0]
                proj = m.cpu + max(0.0, m.cpu - c0) * self.lead() / max(t - t0, 1)
                gated = proj <= p.split_gate
            else:
                gated = False
            cpu = m.seen if p.trig_seen else m.cpu
            hot_host = cpu > (p.trig or TARGET)
            if p.host_trigger and not hot_host:
                continue
            free = [r for r in m.ranges if (r.moving is None or (
                        p.resplit and r.moving.mode == 'right' and r.moving.receiver is m
                        and r.moving.setup <= 0)) and r.width > p.min_width
                    and (not gated or (p.split_ceiling and offered * r.width > p.split_ceiling))
                    and (p.host_trigger or offered * r.width > p.vsplit * (
                        1 + p.jitter * (hash((round(r.lo * 2 ** 40), p.seed)) % 1000) / 1000))
                    and not (p.one_child and getattr(r, 'wait_for', None) in self.transfers)]
            if p.control_host and m.id == 0:
                free = sorted((r for r in m.ranges if r.moving is None and r.width > p.min_width),
                              key=lambda r: -r.width)
            rcpu = (BASE + m.rate * (WRITE_CPU + READS * READ_CPU)) / CORES if p.relief_writes else m.cpu
            if p.host_relief and rcpu > p.host_relief:
                top = max((r.width for r in m.ranges), default=0)
                need = min(8, math.ceil((1 - p.host_relief / rcpu) * m.rate / max(offered * top * p.piece, 1))) - len(m.out)
                extra = sorted((r for r in m.ranges if r.moving is None and r.width > p.min_width
                                and r not in free), key=lambda r: -r.width)
                free = free + extra[:max(0, need - len(free))]
            if p.host_trigger:
                # pieces the excess needs, minus those already on their way out
                need = math.ceil((1 - (p.trig_to or p.trig or TARGET) / max(cpu, 1e-9)) * m.rate / max(
                    offered * max((r.width for r in m.ranges), default=0) * p.piece, 1)) - len(m.out)
                free = sorted(free, key=lambda r: -r.width)[:max(0, need)]
            if p.queue < 10 ** 6:
                free.sort(key=lambda r: -r.width)   # the hottest vnodes first
            for r in free[:max(0, p.lanes + p.queue - len(m.out))]:
                if p.jit and m.out:
                    break                       # the lane is taken: no receiver yet
                asks.append((m, r))
        if p.aging:
            # the hottest machine first; among equals, whoever waited longest
            asks.sort(key=lambda a: (-round(a[0].cpu * 20), -getattr(a[1], 'waits', 0), -a[1].width))
        elif p.hot_first:
            asks.sort(key=lambda a: (-a[0].cpu, -a[1].width))
        else:
            self.rng.shuffle(asks)
        placed = 0
        unseated = 0
        for m, r in asks:
            if p.placements and t < self.next_placement:
                break
            if p.jit and m.out or len(m.out) >= p.lanes + p.queue:
                continue
            mine = sum(q.items for q in m.ranges)
            by_items = p.relief == 'items' and getattr(r, 'waits', 0) < p.look_further

            def relieves(q):
                # 6b314c1: the receiver's items, plus half of the vnode's, under the donor's
                return not by_items or sum(x.items for x in q.ranges) + r.items / 2 < mine
            def inherits(q):
                # its CPU once the writes of the pieces it awaits, and of this one, land on it
                w_cpu = (WRITE_CPU + READS * READ_CPU) / CORES
                coming = sum(offered * x.width for x in q.into if x.setup > 0 or x.mode != 'right')
                return (q.cpu if q.ready <= t else BASE / CORES) + (coming + offered * r.width * p.piece) * w_cpu
            seats = [q for q in self.machines if q is not m and q.ready <= t + BOOT
                     and not (p.control_host and q.id == 0)
                     and len(q.into if not p.seat_active else [x for x in q.into if self.active(x)])
                     < (p.seat_joins if (q.cpu + 0.12 * (len(q.into) + 1) <= SEAT_CPU if p.join_rule == 'seat'
                                         else q.cpu < p.join_reuse and q.cpu + 0.125 * (len(q.into) + 1) <= p.join_max) else 1)
                     and (q.cpu + 0.12 <= SEAT_CPU or q.ready > t)
                     and len(q.ranges) < p.slots and relieves(q)
                     and (not p.seat_load or inherits(q) <= SEAT_CPU)]
            if not seats:
                r.waits = getattr(r, 'waits', 0) + 1
                self.refused += 1
                unseated += 1
                booting = sum(1 for x in self.machines if x.ready > t)
                if p.boots == 'one' and len(self.machines) < p.cap and booting < self.wave:
                    # 6b314c1 (bootWave): one boot at a time, one more every 15 s the
                    # shortage lasts while the fleet has CPU headroom
                    self.launch(m, 1)
                continue
            # pack: an existing machine with headroom before an empty one (Place does this)
            q = min(seats, key=lambda q: (q.ready > t, p.pack and not q.ranges, q.cpu))
            self.worst_wait = max(self.worst_wait, getattr(r, 'waits', 0))
            if len(self.machines) < p.cap:
                self.early_wait = max(self.early_wait, getattr(r, 'waits', 0))
            a = self.cut(m, r, p.piece)
            if a.moving is not None:
                # still copying in: the piece leaves that copy; its zones go straight to q
                old = a.moving
                share = a.items / max(sum(z.items for z in old.ranges), 1.0)
                old.ranges.remove(a)
                old.left -= old.left * share
                old.width -= a.width
                a.moving = None
                if not old.ranges:
                    self.finish(old)
            x = Transfer([a], m, q, a.items, began=t, width=a.width, mode=p.transfer)
            a.moving = x
            m.ranges[-1].wait_for = x            # the donor's remainder waits for this copy
            m.out.append(x)
            q.into.append(x)
            self.transfers.append(x)
            self.count += 1
            if q.ready > t:
                x.setup += q.ready - t
            if p.placements:
                self.next_placement = t + p.placements
            placed += 1
        if unseated and t - self.wave_raised >= 15:
            self.wave, self.wave_raised = self.wave + 1, t
        elif not unseated and t - self.wave_raised >= 60:
            self.wave, self.wave_raised = 1, t
        if p.boots == 'cpu' and live:
            # the provisioner's CPU forecast: the fleet its measured CPU needs at TARGET,
            # projected over the lead time by the growth it sees
            work = sum(m.cpu for m in live) * math.exp(max(0.0, min(live[0].trend, 0.05)) * self.lead())
            want = math.ceil(work / TARGET)
            for _ in range(min(want - len(self.machines), p.cap - len(self.machines))):
                self.launch(None, 1)
        if p.boots == 'linear' and live:
            # cpuBootForecast as coded: the CPU the fleet measures, plus its growth over the
            # last 15 s or more carried 45 s ahead (at most doubling it); hosts at TARGET
            if p.fc_writes:
                work = sum((BASE + m.rate * (WRITE_CPU + READS * READ_CPU)) / CORES for m in live)
            else:
                work = sum(m.cpu for m in live)
            f = self.forecast
            if f is None or t - f[0] > 90:
                self.forecast = f = (t, work, work)
            elif t - f[0] >= 15:
                growth = max(0.0, work - f[1]) * 45 / (t - f[0])
                self.forecast = f = (t, work, work + min(work, growth))
            want = math.ceil(max(work, f[2]) / (p.fc_target or TARGET)) + (1 if unseated else 0)
            for _ in range(min(want - len(self.machines), p.cap - len(self.machines))):
                self.launch(None, 1)
        if p.boots == 'demand':
            # the fleet the measured writes need over the lead time, at TARGET per machine
            per = (CORES * TARGET - BASE) / (WRITE_CPU + READS * READ_CPU)
            ahead = offered * math.exp(max(0.0, min(live[0].trend if live else 0.0, 0.05)) * self.lead())
            want = math.ceil(ahead / per) + (1 if unseated else 0)
            for _ in range(min(want - len(self.machines), p.cap - len(self.machines))):
                self.launch(None, 1)
        if p.spare:
            # keep empty machines ahead of the asks: a seat exists before a request needs one
            empty = sum(1 for x in self.machines if not x.ranges and not x.into)
            if p.spare_rate and any(x.ready > t for x in self.machines):
                empty = p.spare
            for _ in range(min(p.spare - empty, p.cap - len(self.machines))):
                self.launch(None, 1)
        if p.boots == 'waiters' and unseated:
            # one machine for each request left without a seat, less those on their way
            coming = sum(1 for x in self.machines if x.ready > t)
            for _ in range(min(unseated - coming, p.cap - len(self.machines))):
                self.launch(None, 1)
        if self.trace_prov is not None:
            self.trace_prov.append((t, offered, len(live), sum(1 for x in self.transfers if self.active(x)),
                                    sum(len(m.into) for m in live), sum(1 for m in live if m.into)))

    def decide(self, offered):
        p, t = self.p, self.t
        live = [m for m in self.machines if m.ready <= t]
        n = len(self.machines)
        d = max(2, int(math.log2(n)) + 2)
        order = sorted(live, key=lambda m: -m.seen)
        excess = 0.0
        for m in order:
            u = m.seen
            if p.transfer == 'right':
                # writes move at once; a donor may owe copies, up to `owe` items
                stuck = self.owed(m) > p.owe or len(m.out) >= 8
            elif p.transfer == 'graded':
                # one cut-over at a time; escalated transfers only owe copies
                stuck = sum(x.mode == 'pre' for x in m.out) >= p.lanes or len(m.out) >= 8
            else:
                stuck = len(m.out) >= p.lanes
            if stuck:
                if u > HIGH:
                    excess += u - TARGET       # it still needs a machine, later
                    self.blocked['lane'] = self.blocked.get('lane', 0) + 1
                continue
            peers = self.rng.sample(self.machines, min(d, n))
            busy_in = 8 if p.transfer in ('right', 'graded') else p.lanes_in
            cool = [q for q in peers if q is not m and len(q.into) < busy_in]
            # a fresh machine counts as empty; a known one as what it said
            cool.sort(key=lambda q: q.seen)
            hot = u > HIGH
            uneven = p.balance and cool and u > 0.35 and u - self.peer_u(cool[0]) > p.balance
            if not (hot or uneven):
                continue
            if p.placements and t < self.next_placement:
                excess += max(0.0, u - TARGET)
                continue
            target = TARGET if hot else (u + self.peer_u(cool[0])) / 2 if cool else TARGET
            placed = False
            # writes/s the projection gives m; `give` is a share of them
            rate = max(u * CORES - BASE, 1e-9) / WRITE_CPU
            for q in cool:
                qu = self.peer_u(q)
                if hot:
                    give = min(u - target, TARGET - qu) * CORES / WRITE_CPU / rate
                else:
                    give = (u - qu) / 2 * CORES / WRITE_CPU / rate
                if give <= 0.02:
                    continue
                if self.offer(m, q, give):
                    placed = True
                    if p.placements:
                        self.next_placement = t + p.placements
                    break
            if not placed and hot:
                self.blocked['nopeer'] = self.blocked.get('nopeer', 0) + 1
                excess += u - TARGET
                if p.boot == 'ask' and m.booted == 0:
                    self.launch(m, 1)
        if p.boot == 'pool' and excess > 0:
            # what the fleet lacks, in machines at TARGET, minus machines on their way
            need = math.ceil(excess / TARGET - 1e-9)
            coming = sum(1 for m in self.machines if m.ready > t) + sum(
                1 for m in live if not m.ranges and not m.into)
            for _ in range(max(0, need - coming)):
                self.launch(None, 1)

    def peer_u(self, q):
        return q.seen

    def offer(self, m, q, give):
        """m gives q the ranges that carry `give` of its writes, cheapest items first."""
        p = self.p
        # a range still being copied in may be passed on: its copy is redirected (relay)
        free = [r for r in m.ranges if r.moving is None or (
            p.relay and r.moving.receiver is m and r.moving.setup <= 0 and r.moving.mode == 'right')]
        if not free:
            return False
        # least items per unit of width: the most relief per item moved
        free.sort(key=lambda r: r.items / r.width)
        width = sum(r.width for r in m.ranges) * give
        chosen, w, items = [], 0.0, 0.0
        for r in free:
            if w >= width * 0.9 or (items + r.items > p.max_items and chosen):
                break
            if p.carve and w + r.width > width * 1.25 and r.width > p.min_width:
                r = self.cut(m, r, (width - w) / r.width)    # a range may be cut to fit the need
            if len(m.ranges) - len(chosen) <= 1:
                break                                       # keep at least one range
            chosen.append(r)
            w += r.width
            items += r.items
        if not chosen:
            return False
        for r in chosen:
            if r.moving is not None:
                self.detach(r)
        mode = {'graded': 'pre'}.get(p.transfer, p.transfer)
        x = Transfer(chosen, m, q, items, began=self.t, width=w, mode=mode)
        for r in chosen:
            r.moving = x
        m.out.append(x)
        q.into.append(x)
        self.transfers.append(x)
        self.count += 1
        if q.ready > self.t:
            x.setup += q.ready - self.t
        # q will carry these writes: count them now so the next decisions see it
        q.seen = self.peer_u(q) + w * self.load(self.t) * WRITE_CPU / CORES
        m.seen -= w * self.load(self.t) * WRITE_CPU / CORES
        return True

    def detach(self, r):
        """Take r out of the transfer bringing it in; the next one carries its items."""
        x = r.moving
        total = sum(q.items for q in x.ranges) or 1.0
        x.left -= x.left * r.items / total
        x.width -= r.width
        x.ranges.remove(r)
        r.moving = None
        if not x.ranges:
            self.finish(x)

    def launch(self, by, k):
        for _ in range(k):
            self.spawn(self.t + BOOT + self.rng.uniform(0, 3))
            if by is not None:
                by.booted += 1

    def run(self, until):
        while self.t < until:
            self.step()
            for m in self.machines:
                if m.booted and all(x.ready <= self.t for x in self.machines):
                    m.booted = 0
        return self.result()

    def result(self):
        top = self.load(self.t)
        return dict(refused=self.refused, worst_wait=self.worst_wait, early_wait=self.early_wait, snaps=self.snaps, degraded=self.degraded / max(self.written, 1), escalated=self.escalated,
                    broke=self.broke, worst=self.worst, debt=self.debt, machines=len(self.machines),
                    need=math.ceil(top / ((CORES * TARGET - BASE) / WRITE_CPU)),
                    moved=self.moved / max(self.items, 1), transfers=self.count,
                    wait50=sorted(self.waits)[len(self.waits) // 2] if self.waits else 0,
                    wait90=sorted(self.waits)[int(len(self.waits) * .9)] if self.waits else 0)


def simulate(policy, prof, top, seed=1, trace=False, **over):
    pol = POLICIES[policy] if isinstance(policy, str) else policy
    if over:
        pol = Policy(**{**pol.__dict__, **over})
    load, until = profile(prof, top)
    return Sim(pol, load, seed=seed, trace=trace).run(until)


SEEDS = range(1, 6)


def batch(args):
    policy, prof, top, over, consts = args
    saved = {k: globals()[k] for k in consts}
    globals().update(consts)
    try:
        return [simulate(policy, prof, top, seed=s, **over) for s in SEEDS]
    finally:
        globals().update(saved)


def summary(runs):
    held = sum(r['broke'] is None for r in runs)
    worst = sorted(r['worst'] for r in runs)[len(runs) // 2]
    extra = sorted(r['machines'] / max(r['need'], 1) for r in runs)[len(runs) // 2]
    moved = sorted(r['moved'] for r in runs)[len(runs) // 2]
    w90 = sorted(r['wait90'] for r in runs)[len(runs) // 2]
    debt = sorted(r['debt'] for r in runs)[len(runs) // 2]
    broke = [r['broke'] for r in runs if r['broke'] is not None]
    return (f"{held}/{len(runs)} | {worst:.1f} | {min(broke) if broke else '-'} | {extra:.2f} | "
            f"{moved:.2f} | {w90:.0f} | {debt:.2f}")


HEAD = ("| {} | held | worst backlog (s) | first breakdown (s) | machines / needed | items moved / written "
        "| transfer p90 (s) | peak items owed / written |\n|---|---|---|---|---|---|---|---|")


def table(title, label, rows, pool):
    print(f"\n### {title}\n")
    print(HEAD.format(label))
    for name, runs in zip([r[0] for r in rows], pool.map(batch, [r[1] for r in rows])):
        print(f"| {name} | {summary(runs)} |", flush=True)


def levels(pool):
    """Graded transfers: the share of writes acked before their range's items are all there."""
    rows = []
    for rate in (3000, 10000, 30000):
        for prof, top in (('double300', 64000), ('bench90', 64000), ('bench90', 1e6)):
            for pol in ('peer-pre', 'graded', 'peer'):
                rows.append((f"copy {rate} items/s, {prof} to {top:,.0f}, {pol}",
                             (pol, prof, top, {}, dict(COPY_RATE=rate))))
    print("\n### Levels: writes acked on a range still being copied\n")
    print("| variant | held | worst backlog (s) | machines / needed | writes acked before their range was complete |\n"
          "|---|---|---|---|---|")
    for name, rs in zip([r[0] for r in rows], pool.map(batch, [r[1] for r in rows])):
        held = sum(r['broke'] is None for r in rs)
        mid = len(rs) // 2
        worst = sorted(r['worst'] for r in rs)[mid]
        extra = sorted(r['machines'] / r['need'] for r in rs)[mid]
        deg = sorted(r['degraded'] for r in rs)[mid]
        print(f"| {name} | {held}/{len(rs)} | {worst:.1f} | {extra:.2f} | {deg:.1%} |", flush=True)


def linear(pool):
    """The linear runs of 2026-12-01 and what would hold them, with the constants fitted on them."""
    rows = []
    for slope in (50, 100):
        for name, pol, over, consts in (
                ("main, paced (the control)", 'main-vnode', VNODE_L50, L50),
                ("main, unpaced (the variant)", 'main-vnode-unpaced', VNODE_L50, L50),
                ("hosts shed, copy then cut over", 'peer-pre', {}, L50),
                ("hosts shed, grain by grain", 'peer-lots', {}, L50),
                ("hosts shed, grain by grain, copy 3 000 items/s", 'peer-lots', {}, {**L50, 'COPY_RATE': 3000}),
                ("hosts shed, levels", 'graded', {}, L50)):
            rows.append((f"+{slope}/s, {name}", (pol, f'slope{slope}', 64000, over, consts)))
    print("\n### Linear ramps to 64 000, constants fitted on the runs of 2026-12-01\n")
    print("| variant | held | breaks at (writes/s) | machines / needed | host skew at 30 000 | writes on a zone still copied |\n"
          "|---|---|---|---|---|---|")
    for (name, args), rs in zip(rows, pool.map(batch, [r[1] for r in rows])):
        load = profile(args[1], args[2])[0]
        held = sum(r['broke'] is None for r in rs)
        broke = sorted(round(load(r['broke'])) for r in rs if r['broke'] is not None)
        mid = len(rs) // 2
        extra = sorted(r['machines'] / r['need'] for r in rs)[mid]
        skews = sorted(r['snaps'].get(30000, {}).get('skew', 0) for r in rs)
        deg = sorted(r['degraded'] for r in rs)[mid]
        print(f"| {name} | {held}/{len(rs)} | {broke[len(broke) // 2] if broke else '-'} | {extra:.2f} | "
              f"{skews[mid] or '-'} | {deg:.0%} |", flush=True)


def provisioner(pool):
    """The runs of 2026-12-01 15:20 and the fixes tried on their provisioner."""
    cases = [("2 s between placements (run 16:32)", 'prov', {}),
             ("no pause, hottest first (run 16:47)", 'prov-hot', {}),
             ("+ relief by load", 'prov-hot', dict(relief='load')),
             ("+ one child at a time", 'prov-hot', dict(one_child=True)),
             ("+ a machine per waiting lane", 'prov-hot', dict(boots='waiters')),
             ("+ the fleet the measured writes need", 'prov-hot', dict(boots='demand')),
             ("+ two spare machines", 'prov-hot', dict(spare=2)),
             ("coded: load, a machine per waiting lane, two spare", 'prov-fixed', {}),
             ("coded + new zones born at the receiver", 'prov-births', {})]
    lean = [("lean: hot machines ask, CPU-forecast boots, births", 'prov-lean', {})]
    steady = [("steady: copies first, spread thresholds, 2 lanes, 1 spare", 'prov-steady', {}),
              ("steady without the spread", 'prov-steady', dict(jitter=0)),
              ("steady, one copy out a host", 'prov-steady', dict(lanes=1)),
              ("steady, one preload into a host", 'prov-steady', dict(lanes_in=1)),
              ("steady, two spare machines", 'prov-steady', dict(spare=2)),
              ("steady, splits over 50 writes/s", 'prov-steady', dict(vsplit=50))]
    rows = [(f"+{slope}/s, {name}", (pol, f'slope{slope}', 64000, over, PROV_1520))
            for slope in (50, 100, 200) for name, pol, over in cases]
    rows += [(f"+{slope}/s, {name}", (pol, f'slope{slope}', 64000, over, {**PROV_1520, 'TARGET': 0.5}))
             for slope in (50, 100, 200) for name, pol, over in lean]
    rows += [(f"{prof if prof.startswith('bench') else '+' + prof + '/s'}, {name}", (pol, prof if prof.startswith('bench') else f'slope{prof}', 64000, over, PROV_1520))
             for prof in ('50', '100', 'bench90') for name, pol, over in steady]
    print("\n### The provisioner of 2026-12-01 15:20, to 64 000, constants fitted on its runs\n")
    print("| variant | held | breaks at (writes/s) | two hottest hosts at 20 000 | hosts at 8 000 → 20 000 "
          "| longest wait for a seat, fleet under its cap (s) |\n|---|---|---|---|---|---|")
    for (name, args), rs in zip(rows, pool.map(batch, [r[1] for r in rows])):
        load = profile(args[1], args[2])[0]
        held = sum(r['broke'] is None for r in rs)
        broke = sorted(round(load(r['broke'])) for r in rs if r['broke'] is not None)
        mid = len(rs) // 2
        top2 = sorted(r['snaps'].get(20000, {}).get('top2', 1) for r in rs)[mid]
        hosts = sorted(r['snaps'].get(20000, {}).get('hosts', 0) for r in rs)[mid]
        wait = sorted(r['early_wait'] for r in rs)[mid]
        early = sorted(r['snaps'].get(8000, {}).get('hosts', 0) for r in rs)[mid]
        print(f"| {name} | {held}/{len(rs)} | {broke[len(broke) // 2] if broke else '-'} | {top2:.0%} | {early} → {hosts} | {2 * wait} |",
              flush=True)


def campaign():
    from multiprocessing import Pool
    with Pool() as pool:
        rows = [("main (AWS runs broke at 276 s and about 330 s)", ('main', 'bench90', 32000, {}, {})),
                ("main, no pacing of hot donors", ('main', 'bench90', 32000, dict(pace=1.0), {})),
                ("main, no 2 s pause between placements", ('main', 'bench90', 32000, dict(placements=0), {})),
                ("main, neither", ('main', 'bench90', 32000, dict(pace=1.0, placements=0), {})),
                ("main, neither, writes first", ('main', 'bench90', 32000,
                                                 dict(pace=1.0, placements=0, transfer='right'), {}))]
        table("Calibration: main as the runs of 2026-11-30 used it, bench90 to 32 000", "variant", rows, pool)

        rows = []
        for top in (64000, 1e6):
            for name in ['main', 'main+admission', 'peer-pre', 'peer-reactive', 'peer-2lanes',
                         'peer-noadmission', 'peer']:
                rows.append((f"{name}, to {top:,.0f}", (name, 'bench90', top, {}, {})))
            rows.append((f"peer without relay, to {top:,.0f}", ('peer', 'bench90', top, dict(relay=False), {})))
        table("Mechanisms, bench doubling every 90 s", "policy", rows, pool)

        rows = []
        for prof in ['bench60', 'bench90', 'bench180', 'bench300', 'double30', 'double60', 'double90',
                     'double180', 'double300', 'linear600', 'linear1800']:
            for name in ['main', 'peer-reactive', 'peer']:
                rows.append((f"{prof}, {name}", (name, prof, 64000, {}, {})))
        table("Growth profiles, to 64 000 writes/s", "profile, policy", rows, pool)

        rows = []
        for prof in ['double30', 'double60', 'bench90', 'double180', 'double300', 'linear1800', 'linear3600']:
            rows.append((f"{prof}, peer", ('peer', prof, 1e6, {}, {})))
        for top in (16000, 1e7):
            rows.append((f"bench90 to {top:,.0f}, peer", ('peer', 'bench90', top, {}, {})))
        table("Growth profiles, to 1 000 000 writes/s, and scale", "profile, policy", rows, pool)

        rows = []
        for init in (1, 4, 16, 64):
            for carve in (True, False):
                rows.append((f"{init} ranges/machine, {'cut to fit' if carve else 'fixed ranges'}",
                             ('peer', 'bench90', 1e6, dict(initial_ranges=init, carve=carve), {})))
        for mw in (1 / 256, 1 / 65536):
            rows.append((f"narrowest range 1/{round(1 / mw)}", ('peer', 'bench90', 1e6, dict(min_width=mw), {})))
        for mx in (1e5, 5e5, 1e7):
            rows.append((f"at most {mx:,.0f} items a transfer", ('peer', 'bench90', 1e6, dict(max_items=mx), {})))
        for sp in (1e5, 1e7):
            rows.append((f"split above {sp:,.0f} items", ('peer', 'bench90', 1e6, dict(split_items=sp), {})))
        for owe in (1e5, 1e6):
            rows.append((f"owe at most {owe:,.0f} items", ('peer', 'bench90', 1e6, dict(owe=owe), {})))
        for vn in (1, 2, 8):
            rows.append((f"{vn} vnodes/machine", ('peer', 'bench90', 1e6, dict(vnodes=vn), {})))
        table("Granularity, peer, bench90 to 1 000 000 writes/s", "variant", rows, pool)

        rows = []
        for rate in (1000, 3000, 6000):
            for pol in ('peer', 'peer-pre'):
                rows.append((f"copy {rate} items/s, {pol}", (pol, 'bench90', 64000, {}, dict(COPY_RATE=rate))))
        for boot in (20, 60, 100):
            rows.append((f"boot {boot} s, peer", ('peer', 'bench90', 64000, {}, dict(BOOT=boot))))
            rows.append((f"boot {boot} s, peer, double180", ('peer', 'double180', 64000, {}, dict(BOOT=boot))))
        for cpu in (0.0004, 0.0009):
            rows.append((f"{cpu * 1000:.1f} ms a write, peer", ('peer', 'bench90', 64000, {}, dict(WRITE_CPU=cpu))))
        table("Sensitivity to the measured constants, to 64 000 writes/s", "variant", rows, pool)

        rows = []
        for prof in ('double30', 'double20'):
            for adm, copy in ((False, 'first'), (True, 'first'), (True, 'slack')):
                rows.append((f"{prof}, {'admission, copies ' + copy if adm else 'no admission'}",
                             ('peer', prof, 64000, dict(admission=adm, copy=copy), {})))
        table("Backpressure when the load outruns the transfers", "variant", rows, pool)

        levels(pool)

        rows = []
        for high in (0.6, 0.7, 0.8):
            for bal in (0, 0.25):
                rows.append((f"shed over {high}, balance {bal}", ('peer', 'bench90', 1e6, dict(), dict(HIGH=high))
                             if bal else ('peer', 'bench90', 1e6, dict(balance=0), dict(HIGH=high))))
        table("Anticipation, peer, bench90 to 1 000 000 writes/s", "variant", rows, pool)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('what', choices=['run', 'campaign', 'levels', 'linear', 'provisioner'])
    ap.add_argument('--policy', default='peer')
    ap.add_argument('--profile', default='bench90')
    ap.add_argument('--to', type=float, default=64000)
    ap.add_argument('--seed', type=int, default=1)
    a = ap.parse_args()
    if a.what == 'run':
        print(simulate(a.policy, a.profile, a.to, a.seed, trace=True))
    elif a.what in ('levels', 'linear', 'provisioner'):
        from multiprocessing import Pool
        with Pool() as pool:
            globals()[a.what](pool)
    else:
        campaign()


if __name__ == '__main__':
    main()
