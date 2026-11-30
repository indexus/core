"""Scale-out under a load that doubles: who waits for what.

One second per step. Writes are uniform over the address space and a vnode
serves its share. A split gives half of a vnode's share to a new vnode on
another machine, as fast as its zones are transferred; the new vnode serves
what it has received at once.

    python3 ops/experiment/sizing/scale_out.py [--trace N]

Measured on aws-rem85-final-1130-132532 (2026-11-30): the ramp, the boot
delay, the admission rule of a receiver, one transfer out per machine, the
transfer rate of lots (about 400 zones/s) and of units (1 700 to 3 400).
Fitted: the CPU of a write (0.7 ms) and how long a seat stays taken at least
(40 s). The model has no network, no memory and no disk.
"""
import argparse
import math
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
LOTS, UNITS = 400, 2000  # zones/s of one transfer


def offered(t):
    """Writes per second at second t: a plateau, then a ramp to the double."""
    step, into = divmod(t, RAMP + PLATEAU)
    if step >= len(LEVELS) - 1:
        return LEVELS[-1]
    low, high = LEVELS[step], LEVELS[step + 1]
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
    ask: str = 'vnode'         # vnode: each vnode over its write limit asks, and waits
                               # machine: a machine over its target gives what its excess needs
    order: str = 'oldest'      # oldest: the oldest request first; hottest: the hottest machine first
    seats: str = 'one'         # one: one join per machine (two under 30 %); headroom: what its CPU admits
    lanes: str = 'one'         # one: one transfer out per machine; headroom: as seats
    boots: str = 'one'         # one: one machine at a time while a source waits
                               # sources: one per waiting source machine; load: what the load needs
    rate: float = LOTS
    paced: bool = True         # a transfer slows down on a machine over the admission target


def run(policy, seconds=500, trace=None):
    ready = {0: 0, 1: 0}                 # machine -> second it can receive from
    vnodes = [VNode(m, .25) for m in (0, 0, 1, 1)]
    booting = []
    bad, sustained, host_seconds, peak_wait, peak_join, stop = 0, 0, 0, 0, 0, None
    for t in range(seconds):
        rate = offered(t)
        for at in [b for b in booting if b <= t]:
            booting.remove(at)
            ready[len(ready)] = t
        joins = [v for v in vnodes if v.donor]
        writes = {m: 0.0 for m in ready}
        coming = {m: 0.0 for m in ready}     # share on its way to the machine
        leaving = {m: 0.0 for m in ready}
        inbound = {m: 0 for m in ready}
        outbound = {m: [] for m in ready}
        for v in vnodes:
            writes[v.machine] += v.share * rate
        for v in joins:
            coming[v.machine] += v.owed
            leaving[v.donor.machine] += v.owed
            inbound[v.machine] += 1
            outbound[v.donor.machine].append(v)
        active = {m: outbound[m] if policy.lanes == 'headroom' else outbound[m][:1] for m in ready}
        demand = {m: writes[m] * WRITE_CORE + JOIN_CORE * (inbound[m] + len(active[m])) for m in ready}
        cpu = {m: demand[m] / CORES for m in ready}
        acked = sum(writes[m] * min(1, CORES / demand[m]) for m in ready if demand[m]) / rate
        bad = bad + 1 if acked < .95 else 0
        host_seconds += len(ready) + len(booting)
        if t % (RAMP + PLATEAU) == PLATEAU - 1 and bad == 0:
            sustained = rate
        if bad >= 20:
            stop = t
            break

        for v in vnodes:
            v.items += v.share * rate
        # Transfers: the share follows the zones.
        for m in ready:
            for v in active[m]:
                speed = policy.rate
                hot = max(cpu[m], cpu[v.machine])
                if policy.paced and hot > ADMIT:
                    speed *= max(.25, (1 - hot) / (1 - ADMIT))
                moved = min(speed, v.unmoved)
                part = v.owed * moved / v.unmoved if v.unmoved else 0
                v.unmoved += v.owed * rate - moved      # what is not moved yet keeps filling
                v.owed -= part
                v.share += part
                v.donor.share -= part
                v.items += moved
                v.donor.items -= moved
                if v.unmoved <= 0 and t - v.since >= JOIN_SECONDS:
                    v.share += v.owed
                    v.donor.share -= v.owed
                    v.donor, v.owed = None, 0

        # What each machine will carry once its transfers are done.
        after = {m: (writes[m] + (coming[m] - leaving[m]) * rate) * WRITE_CORE / CORES for m in ready}
        promised = {}                                     # share and zones a vnode already gives away
        for v in joins:
            share, zones = promised.get(v.donor, (0, 0))
            promised[v.donor] = share + v.owed, zones + v.unmoved
        # Who asks.
        if policy.ask == 'vnode':
            for v in vnodes:
                if v.asked < 0 and v not in promised and v.share * rate > WRITES_LIMIT:
                    v.asked = t
        else:
            for v in vnodes:
                v.asked = -1                              # nothing waits from one second to the next
            for m in ready:
                excess = after[m] - PRESSURE
                mine = sorted((v for v in vnodes if v.machine == m and not v.donor), key=lambda v: promised.get(v, (0, 0))[0] - v.share)
                for v in mine:
                    if excess <= 0:
                        break
                    v.asked = t
                    excess -= (v.share - promised.get(v, (0, 0))[0]) / 2 * rate * WRITE_CORE / CORES
        waiting = [v for v in vnodes if v.asked >= 0]
        waiting.sort(key=(lambda v: (-after[v.machine], -v.share)) if policy.order == 'hottest' else (lambda v: v.asked))

        def seats(m):
            if ready[m] > t or cpu[m] + BUDGET > ADMIT:
                return 0
            if policy.seats == 'one':
                return max(0, (2 if cpu[m] < .30 else 1) - inbound[m])
            return int((ADMIT - max(cpu[m], after[m])) / BUDGET)
        free = {m: seats(m) for m in ready}
        offers = sum(free.values())
        unplaced = []
        for v in waiting:
            given, zones = promised.get(v, (0, 0))
            share = (v.share - given) / 2                 # half of what it has not promised yet
            half = share * rate * WRITE_CORE / CORES
            options = [m for m in ready if m != v.machine and free[m] > 0 and after[m] + half < max(after[v.machine] - half, PRESSURE)]
            if policy.lanes == 'headroom' and len(outbound[v.machine]) >= CORES:
                options = []                              # one transfer out per core at most
            if not options:
                unplaced.append(v)
                continue
            m = min(options, key=lambda m: after[m])
            free[m] -= 1
            after[m] += half
            after[v.machine] -= half
            child = VNode(m, 0, donor=v, owed=share, unmoved=max(1, (v.items - zones) / 2), since=t)
            outbound[v.machine].append(child)
            promised[v] = given + share, zones + child.unmoved
            v.asked = -1
            vnodes.append(child)

        # Machines to start.
        if policy.boots == 'one':
            want = 1 if unplaced and not booting else 0
        elif policy.boots == 'sources':
            want = len({v.machine for v in unplaced}) - len(booting)
        else:
            # What the load needs at the target, the growth of the last 15 s kept up while a machine boots.
            ahead = rate + (rate - offered(max(0, t - 15))) / 15 * BOOT_SECONDS
            want = math.ceil(ahead * WRITE_CORE / (CORES * PRESSURE)) - len(ready) - len(booting)
        booting += [t + BOOT_SECONDS] * max(0, min(want, MACHINES_MAX - len(ready) - len(booting)))

        peak_wait = max(peak_wait, len(unplaced))
        peak_join = max(peak_join, len(joins))
        if trace is not None and t % 15 == 0:
            loads = sorted(round(100 * c) for c in cpu.values())
            trace.append((t, round(rate), round(acked, 3), len(ready), len(vnodes), len(unplaced), len(joins), offers, loads[len(loads) // 2], loads[-1]))
    return dict(stop=stop, sustained=round(sustained), machines=len(ready), vnodes=len(vnodes), host_seconds=host_seconds,
                peak_wait=peak_wait, peak_join=peak_join)


RUN = Policy('as the run of 2026-11-30')
PULL = dict(ask='machine', order='hottest', seats='headroom', lanes='headroom', boots='load')
POLICIES = [
    RUN,
    Policy('+ one boot per waiting source machine', boots='sources'),
    Policy('+ seats by headroom', seats='headroom'),
    Policy('+ transfers by unit', rate=UNITS),
    Policy('machines give their excess, lots', **PULL),
    Policy('machines give their excess, units', **PULL, rate=UNITS),
    Policy('machines give their excess, units, relief not paced', **PULL, rate=UNITS, paced=False),
]


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--trace', type=int, default=-1, help='print the run of this policy every 15 s')
    args = parser.parse_args()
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
