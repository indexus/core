"""Scale-out under a load that doubles: who waits for what.

One second per step. Writes are uniform over the address space and a vnode
serves its share. A split gives half of a vnode's share to a new vnode on
another machine, as fast as its zones are transferred; the new vnode serves
what it has received at once.

    python3 ops/experiment/sizing/scale_out.py [--trace N] [--to WRITES]

Two families of policies share these mechanics. The central ones are the
core as it is: vnodes ask a provisioner, which surveys every machine, places
and boots. The peer one has no provisioner: each machine acts on its own
load and on what the peers it gossips with told it (PEER-SCALE in
docs/design/peer-scale-out.md).

Measured on aws-rem85-final-1130-132532 (2026-11-30): the ramp, the boot
delay, the admission rule of a receiver, one transfer out per machine and the
transfer rate of lots (about 400 zones/s). A join by units moved 2 000 zones/s
in process on 2026-11-30; a fold by units 3 660 on AWS at the median, with no
load. Fitted: the CPU of a write (0.7 ms) and how long a seat stays taken at
least (40 s). The model has no network, no memory and no disk.
"""
import argparse
import math
import random
from dataclasses import dataclass

CORES = 4
WRITE_CORE = 0.0007      # cores per write/s: 2 000 writes/s used 1.4 cores
JOIN_CORE = 0.25         # cores a transfer costs each end while it runs
ADMIT = 0.60             # a receiver is admitted under this CPU, budget included
BUDGET = 0.12            # the receiver budget added to the measured CPU
PRESSURE = 0.50          # CPU_TARGET_PCT: a machine above it wants relief
WRITES_LIMIT = 50        # SCALING_WRITES: a vnode above it asks to split
BOOT_SECONDS = 22        # from the request to a machine that can receive
JOIN_SECONDS = 40        # a seat stays taken at least this long
MACHINES_MAX = 40
LEVELS = [2000, 4000, 8000, 16000, 32000, 64000]
RAMP = PLATEAU = 45
LOTS, UNITS = 300, 3000  # zones/s of one transfer: lots as the founders of 2026-11-30 gave, units as folds moved
WINDOW = 10              # seconds a machine looks at its CPU before it counts
POLL = 15                # seconds between two asks of a waiting vnode: the founders of 2026-11-30 asked every 14 to 15 s
GOSSIP = 2               # seconds between two rounds: one partner per XOR bucket, log2 N of them
PLACEMENTS = 0.5         # the provisioner admits one launch batch every 2 s (GlobalAPICooldown)


def offered(t, levels=None):
    """Writes per second at second t: a plateau, then a ramp to the double."""
    levels = levels or LEVELS
    step, into = divmod(t, RAMP + PLATEAU)
    if step >= len(levels) - 1:
        return levels[-1]
    low, high = levels[step], levels[step + 1]
    return low + (high - low) * max(0, into - PLATEAU) / RAMP


@dataclass(eq=False)
class VNode:
    machine: int
    share: float
    items: float = 0
    asked: int = -1            # when it asked for a receiver; -1: it does not wait
    donor: 'VNode' = None      # the vnode it receives from
    owed: float = 0            # share it has still to receive
    unmoved: float = 0         # zones it has still to receive
    since: int = 0             # when its join began


@dataclass
class Policy:
    name: str
    place: str = 'central'     # central: vnodes ask a provisioner; peers: machines act on their own
    ask: str = 'vnode'         # vnode: each vnode over its write limit asks, and waits
                               # pressure: only while its machine is over the CPU target (SCALE-2)
    seats: str = 'one'         # one: one join per machine (two under 30 %); headroom: what its CPU admits
    lanes: int = 1             # transfers out of a machine at one time (HOST-COPY-1); 0: what its writes need
    boots: str = 'one'         # one: one machine at a time while a source waits
                               # sources: one per waiting source machine; load: what the load needs (BOOT-1)
    rate: float = LOTS
    paced: bool = True         # a transfer slows down on a machine over the admission target
    placements: float = 0      # launch batches the provisioner admits per second; 0: no bound
    seed: int = 1              # of the peers' gossip partners, boot draws and polls
    order: str = 'oldest'      # which waiting request a seat goes to: oldest, the first to poll (poll),
                               # or the vnode with the most writes (hottest)


class Fleet:
    """The machines, their vnodes and what one second does to them."""

    def __init__(self, policy, scale=1, levels=None, cap=MACHINES_MAX):
        self.policy, self.levels, self.cap = policy, levels or [n * scale for n in LEVELS], cap
        self.ready = {m: 0 for m in range(2 * scale)}        # machine -> second it can receive from
        self.vnodes = [VNode(m, .25 / scale) for m in range(2 * scale) for _ in (0, 1)]
        self.booting = []                                    # seconds at which a machine arrives
        self.t = 0

    def account(self):
        """Who carries what at this second."""
        ready, policy = self.ready, self.policy
        self.rate = rate = offered(self.t, self.levels)
        self.joins = joins = [v for v in self.vnodes if v.donor]
        self.writes = writes = {m: 0.0 for m in ready}
        coming = {m: 0.0 for m in ready}                     # share on its way to the machine
        leaving = {m: 0.0 for m in ready}
        self.inbound = inbound = {m: 0 for m in ready}
        self.outbound = outbound = {m: [] for m in ready}
        for v in self.vnodes:
            writes[v.machine] += v.share * rate
        for v in joins:
            coming[v.machine] += v.owed
            leaving[v.donor.machine] += v.owed
            inbound[v.machine] += 1
            outbound[v.donor.machine].append(v)
        # Transfers out at one time: a count, or as many as it takes to give
        # zones as fast as the machine writes them (lanes == 0), within its cores.
        lanes = (lambda m: policy.lanes) if policy.lanes else (lambda m: min(CORES, max(1, math.ceil(writes[m] / policy.rate))))
        self.active = active = {m: outbound[m][:lanes(m)] for m in ready}
        demand = {m: writes[m] * WRITE_CORE + JOIN_CORE * (inbound[m] + len(active[m])) for m in ready}
        self.cpu = {m: demand[m] / CORES for m in ready}
        self.acked = sum(writes[m] * min(1, CORES / demand[m]) for m in ready if demand[m]) / rate
        # What each machine will carry once its transfers are done.
        self.after = {m: (writes[m] + (coming[m] - leaving[m]) * rate) * WRITE_CORE / CORES for m in ready}

    def transfer(self):
        """One second of writes and of transfers: the share follows the zones."""
        rate, policy, cpu, t = self.rate, self.policy, self.cpu, self.t
        for v in self.vnodes:
            v.items += v.share * rate
        for m in self.ready:
            for v in self.active[m]:
                speed = policy.rate
                hot = max(cpu[m], cpu[v.machine])
                if policy.paced and hot > ADMIT:
                    speed *= max(.25, (1 - hot) / (1 - ADMIT))
                moved = min(speed, v.unmoved)
                part = v.owed * moved / v.unmoved if v.unmoved else 0
                v.unmoved += v.owed * rate - moved          # what is not moved yet keeps filling
                v.owed -= part
                v.share += part
                v.donor.share -= part
                v.items += moved
                v.donor.items -= moved
                if v.unmoved <= 0 and t - v.since >= JOIN_SECONDS:
                    v.share += v.owed
                    v.donor.share -= v.owed
                    v.donor, v.owed = None, 0

    def promised(self):
        """Share and zones each vnode already gives away."""
        promised = {}
        for v in self.joins:
            share, zones = promised.get(v.donor, (0, 0))
            promised[v.donor] = share + v.owed, zones + v.unmoved
        return promised

    def split(self, v, m, promised):
        """A new vnode on machine m takes half of what v has not promised yet."""
        given, zones = promised.get(v, (0, 0))
        share = (v.share - given) / 2
        half = share * self.rate * WRITE_CORE / CORES
        self.after[m] += half
        self.after[v.machine] -= half
        child = VNode(m, 0, donor=v, owed=share, unmoved=max(1, (v.items - zones) / 2), since=self.t)
        self.outbound[v.machine].append(child)
        self.inbound[m] += 1
        promised[v] = given + share, zones + child.unmoved
        self.vnodes.append(child)

    def boot(self, count):
        """Starts count machines, within the cap; returns how many it started."""
        room = count if self.cap is None else min(count, self.cap - len(self.ready) - len(self.booting))
        self.booting += [self.t + BOOT_SECONDS] * max(0, room)
        return max(0, room)


def central(fleet, state):
    """Vnodes ask, a provisioner that surveys every machine places and boots."""
    policy, t, rate, ready, cpu, after, inbound = fleet.policy, fleet.t, fleet.rate, fleet.ready, fleet.cpu, fleet.after, fleet.inbound
    promised = fleet.promised()
    # Who asks. A request waits until it is placed, or until its machine cools.
    for v in fleet.vnodes:
        if policy.ask == 'pressure' and after[v.machine] <= PRESSURE:
            v.asked = -1
        elif v.asked < 0 and v not in promised and v.share * rate > WRITES_LIMIT:
            v.asked = t
    waiting = sorted((v for v in fleet.vnodes if v.asked >= 0), key=lambda v: v.asked)
    asking = len(waiting)
    if policy.order == 'hottest':
        waiting.sort(key=lambda v: -v.share)
    elif policy.order == 'poll':
        # A request is seen only when its vnode asks again; who asks first in
        # the second a seat frees takes it.
        rng = state.setdefault('rng', random.Random(policy.seed))
        phase = state.setdefault('phase', {})
        waiting = [v for v in waiting if (t - v.asked) % POLL == phase.setdefault(id(v), rng.randrange(POLL))]
        rng.shuffle(waiting)

    def seats(m):
        if ready[m] > t or cpu[m] + BUDGET > ADMIT:
            return 0
        if policy.seats == 'one':
            return max(0, (2 if cpu[m] < .30 else 1) - inbound[m])
        return int((ADMIT - max(cpu[m], after[m])) / BUDGET)
    free = {m: seats(m) for m in ready}
    offers = sum(free.values())
    state['credit'] = min(1, state.get('credit', 1) + policy.placements) if policy.placements else len(waiting)
    unplaced = []
    for v in waiting:
        given, _ = promised.get(v, (0, 0))
        half = (v.share - given) / 2 * rate * WRITE_CORE / CORES
        # Place: the receiver must end strictly cooler than the donor (reliefRule).
        options = [m for m in ready if m != v.machine and free[m] > 0 and after[m] + half < after[v.machine] - half] if state['credit'] >= 1 else []
        if not options:
            unplaced.append(v)
            continue
        m = min(options, key=lambda m: after[m])
        free[m] -= 1
        state['credit'] -= 1
        inbound[m] -= 1                                   # split counts it; seats already did
        fleet.split(v, m, promised)
        v.asked = -1

    # Machines to start.
    booting = fleet.booting
    still = [v for v in fleet.vnodes if v.asked >= 0]
    if policy.boots == 'one':
        want = 1 if still and not booting else 0
    elif policy.boots == 'sources':
        want = len({v.machine for v in still}) - len(booting)
    else:
        # BOOT-1: what the load of the last 10 s needs at the target, its growth
        # over 30 s kept up for those 10 s and the 30 s a machine takes to
        # carry load.
        base = offered(max(0, t - 10), fleet.levels)
        growth = max(0, base - offered(max(0, t - 30), fleet.levels)) / 30
        ahead = base + min(base, growth * 40)
        want = math.ceil(ahead * WRITE_CORE / (CORES * PRESSURE)) - len(ready) - len(booting)
    fleet.boot(want)
    return asking - (len(waiting) - len(unplaced)), offers


def peers(fleet, state):
    """No provisioner: each machine acts on its own load and on what the peers
    it gossips with told it (PEER-SCALE, internal/peerscale).

      gossip   every GOSSIP seconds a machine exchanges, with one peer per
               XOR bucket (log2 N of them), its load and the machines it is
               starting
      give     a machine over the target offers half of its largest vnode to
               the coolest machines it heard of. A taker admits unless that
               leaves it over the target and hotter than the giver, with the
               seats of today: one join, two when it is cold
      divide   a machine over the target counts what the fleet needs for
               each machine, from its own load and those it heard, and no
               more than it needs itself. Two machines that each hold less
               than one machine's worth pool it at the one that holds more.
               Whoever holds a whole machine's worth, and has been over the
               target for WINDOW seconds, starts one

    A machine looks ahead by its own measures: the growth of its writes over
    WINDOW, kept up for the time a start takes: a boot, a window and a join.
    """
    policy, t, rate, ready, cpu, after = fleet.policy, fleet.t, fleet.rate, fleet.ready, fleet.cpu, fleet.after
    rng = state.setdefault('rng', random.Random(policy.seed))
    views, heard, hot, lead, kids, asked, credit, given, held = (
        state.setdefault(k, {}) for k in ('views', 'heard', 'hot', 'lead', 'kids', 'asked', 'credit', 'given', 'held'))
    live = [m for m in ready if ready[m] <= t]
    for m in live:
        if m not in views:                                # it just arrived: it knows its parent
            parent = state.get('parent', {}).get(m)
            views[m] = {} if parent is None else {parent: after[parent]}
            heard[m] = {}
            if parent is not None:
                lead[parent] = lead[m] = t - asked[m] + WINDOW + JOIN_SECONDS   # a boot, a window and a join
    if t % GOSSIP == 0 and len(live) > 1:
        partners = max(1, math.ceil(math.log2(len(live))))
        for m in live:
            views[m], heard[m] = {}, {}                   # what it heard this round, nothing older
        for m in live:
            for p in rng.sample(live, min(partners, len(live))):
                if p == m:
                    continue
                views[m][p], views[p][m] = after[p], after[m]
                heard[m][p], heard[p][m] = len(kids.get(p, ())), len(kids.get(m, ()))
                a, b = credit.get(m, 0), credit.get(p, 0)
                if 0 < a < 1 and 0 < b < 1:               # neither needs a whole machine: they pool
                    giver, taker = (m, p) if (a, -m) < (b, -p) else (p, m)
                    until = t + lead.get(taker, BOOT_SECONDS + WINDOW + JOIN_SECONDS)
                    given[giver] = given.get(giver, []) + [(until, credit[giver])]
                    held[taker] = held.get(taker, []) + [(until, credit[giver])]
                    credit[taker] += credit[giver]
                    credit[giver] = 0

    promised = fleet.promised()
    mine = {m: [] for m in ready}
    for v in fleet.vnodes:
        if not v.donor:
            mine[v.machine].append(v)
    # Give: a machine over the target offers half of its largest vnode to the
    # coolest machine it heard of, which admits with what it carries now.
    def seat(m):
        if cpu[m] + BUDGET > ADMIT:
            return False
        if policy.seats == 'one':                         # the admission of today: one join, two when cold
            return fleet.inbound[m] < (2 if cpu[m] < .30 else 1)
        return cpu[m] + BUDGET * (fleet.inbound[m] + 1) <= ADMIT
    # Machines give at their own pace: in no set order. A taker that holds its
    # seat for the hottest giver it heard of serves the hottest first.
    givers = list(live)
    rng.shuffle(givers)
    if policy.order == 'hottest':
        givers.sort(key=lambda p: -after[p])
    for p in givers:
        while after[p] > PRESSURE:
            v = max(mine[p], key=lambda v: v.share - promised.get(v, (0, 0))[0], default=None)
            half = (v.share - promised.get(v, (0, 0))[0]) / 2 * rate * WRITE_CORE / CORES if v else 0
            known = sorted((m for m in views[p] if views[p][m] < after[p]), key=views[p].get)[:3]
            taker = next((m for m in known if half > 0 and seat(m) and after[m] + half <= max(after[p] - half, PRESSURE)), None)
            for m in known:
                views[p][m] = after[m]                    # the answer tells it the truth
            if taker is None:
                break
            fleet.split(v, taker, promised)
            views[p][taker] = after[taker]

    # Divide.
    growth = max(0, rate / offered(max(0, t - WINDOW), fleet.levels) - 1) / WINDOW   # of its own writes, per second
    waiting = 0
    for m in live:
        booting = kids[m] = [k for k in kids.get(m, ()) if k[0] > t]   # (arrival, the part its own load paid for)
        given[m] = [g for g in given.get(m, ()) if g[0] > t]
        held[m] = [h for h in held.get(m, ()) if h[0] > t]
        ahead = after[m] * (1 + min(1, growth * lead.get(m, BOOT_SECONDS + WINDOW + JOIN_SECONDS)))
        if ahead <= PRESSURE:
            hot.pop(m, None)
            credit[m] = 0
            continue
        since = hot.setdefault(m, t)
        if after[m] > PRESSURE and not fleet.outbound[m] and not booting:
            waiting += 1
        # What the fleet needs for each of its machines, as this one sees it:
        # its own load and those it heard this round, over itself, them and
        # the machines they are starting.
        loads = [after[m] if p == m else views[m][p] for p in [m, *views[m]]]
        coming = len(booting) + sum(heard.get(m, {}).values())
        fleet_need = sum(loads) * (ahead / after[m]) / PRESSURE / (len(loads) + coming) - 1
        # A machine it starts spends a machine of credit: what peers handed
        # to it first, its own for the rest.
        own = min(ahead / PRESSURE - 1 - sum(k[1] for k in booting), fleet_need)
        credit[m] = max(0, own - sum(g[1] for g in given[m]) + sum(h[1] for h in held[m]))
        if t - since < WINDOW:                            # a burst starts nothing
            continue
        for _ in range(fleet.boot(int(credit[m]))):
            left = 1.0
            for i, (until, amount) in enumerate(held[m]):
                spent = min(left, amount)
                held[m][i], left = (until, amount - spent), left - spent
            booting.append((t + BOOT_SECONDS, left))
            credit[m] -= 1
            state.setdefault('births', []).append((t + BOOT_SECONDS, m, t))
    return waiting, sum(1 for m in live if after[m] < PRESSURE)


def run(policy, seconds=500, trace=None, scale=1, levels=None, cap=MACHINES_MAX):
    fleet, state = Fleet(policy, scale, levels, cap), {}
    place = peers if policy.place == 'peers' else central
    bad, sustained, host_seconds, peak_wait, peak_join, stop = 0, 0, 0, 0, 0, None
    for t in range(seconds):
        fleet.t = t
        for at in [b for b in fleet.booting if b <= t]:
            fleet.booting.remove(at)
            m = len(fleet.ready)
            fleet.ready[m] = t
            for birth in [b for b in state.get('births', ()) if b[0] == at][:1]:
                state['births'].remove(birth)
                state.setdefault('parent', {})[m] = birth[1]
                state.setdefault('asked', {})[m] = birth[2]
        fleet.account()
        bad = bad + 1 if fleet.acked < .95 else 0
        host_seconds += len(fleet.ready) + len(fleet.booting)
        if t % (RAMP + PLATEAU) == PLATEAU - 1 and bad == 0:
            sustained = fleet.rate
        if bad >= 20:
            stop = t
            break
        fleet.transfer()
        waiting, offers = place(fleet, state)
        peak_wait = max(peak_wait, waiting)
        peak_join = max(peak_join, len(fleet.joins))
        if trace is not None and t % 15 == 0:
            loads = sorted(round(100 * c) for c in fleet.cpu.values())
            trace.append((t, round(fleet.rate), round(fleet.acked, 3), len(fleet.ready), len(fleet.vnodes), waiting, len(fleet.joins), offers, loads[len(loads) // 2], loads[-1]))
    return dict(stop=stop, sustained=round(sustained), machines=len(fleet.ready), vnodes=len(fleet.vnodes), host_seconds=host_seconds,
                peak_wait=peak_wait, peak_join=peak_join)


RUN = Policy('as the run of 2026-11-30', order='poll')
RULE = dict(ask='pressure', boots='load', paced=False, order='poll')   # the core since 2026-11-30, with its provisioner
PEERS = dict(place='peers', paced=False, lanes=2, order='hottest')   # PEER-SCALE: no provisioner, two transfers out of four cores
POLICIES = [
    RUN,
    Policy('+ one boot per waiting source machine', boots='sources'),
    Policy('+ seats by headroom', seats='headroom'),
    Policy('+ transfers by unit', rate=UNITS),
    Policy('the rule, lots', **RULE),
    Policy('the rule, units at 2 000 zones/s', **RULE, rate=2000),
    Policy('the rule, units at 3 000 zones/s', **RULE, rate=UNITS),
    Policy('the rule, units at 3 000 zones/s, two lanes', **RULE, rate=UNITS, lanes=2),
    Policy('the rule, units at 3 000 zones/s, seat to the hottest', **{**RULE, 'order': 'hottest'}, rate=UNITS),
    Policy('peers, units at 3 000 zones/s', **PEERS, rate=UNITS),
    Policy('peers, units at 2 000 zones/s', **PEERS, rate=2000),
]


def climb(policy, top, half=45):
    """Doubles the load from 2 000 writes/s until it passes top, with no cap on
    the machines, and prints the fleet at the end of each ramp."""
    global RAMP, PLATEAU
    levels = [LEVELS[0]]
    while levels[-1] < top:
        levels.append(2 * levels[-1])
    was, trace = (RAMP, PLATEAU), []
    RAMP = PLATEAU = half
    try:
        s = run(policy, seconds=2 * half * len(levels), trace=trace, levels=levels, cap=None)
    finally:
        RAMP, PLATEAU = was
    print('     t   writes/s  acked machines  needed  vnodes waiting cpu_median cpu_max')
    for row in trace:
        if row[0] % (2 * half) == 2 * half - 15:
            needed = math.ceil(row[1] * WRITE_CORE / (CORES * PRESSURE))
            print(f'{row[0]:6d} {row[1]:10d} {row[2]:6.3f} {row[3]:8d} {needed:7d} {row[4]:7d} {row[5]:7d} {row[8]:10d} {row[9]:7d}')
    print('stopped at', s['stop'], 's' if s['stop'] else '', '- last plateau held:', s['sustained'], 'writes/s')
    return s


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--trace', type=int, default=-1, help='print the run of this policy every 15 s')
    parser.add_argument('--to', type=int, help='double the load from 2 000 writes/s until it passes this, with the peers')
    parser.add_argument('--rate', type=int, default=5000, help='zones/s of one transfer, with --to')
    parser.add_argument('--central', action='store_true', help='with --to: the rule of the core and its provisioner')
    args = parser.parse_args()
    if args.to:
        policy = Policy('c', **RULE, rate=args.rate, lanes=0, placements=PLACEMENTS) if args.central else Policy('p', **PEERS, rate=args.rate)
        climb(policy, args.to)
        return
    print(f'{"policy":52s} stop sustained machines vnodes host_s waiting joining')
    for i, policy in enumerate(POLICIES):
        trace = [] if i == args.trace else None
        s = run(policy, trace=trace)
        print(f'{policy.name:52s} {str(s["stop"] or "-"):>4s} {s["sustained"]:9d} {s["machines"]:8d} {s["vnodes"]:6d} {s["host_seconds"]:6d} {s["peak_wait"]:7d} {s["peak_join"]:7d}')
        if trace:
            print('    t  rate acked machines vnodes waiting joining offers cpu_median cpu_max')
            for row in trace:
                print('   ', *row)


if __name__ == '__main__':
    main()
