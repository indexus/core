"""Contraction after a load: what each fold policy frees and what it copies.

A vnode folds into its sibling: the one vnode that inherits its whole cell.
The geometry leaves no other choice of pair, so a policy only decides which
side gives, which pairs wait, and whether vnodes are moved afterwards to
empty machines. The model counts vnodes, machines still occupied and items
copied. It knows nothing of time, latency or safety.

    python3 ops/experiment/sizing/contraction.py --seeds 200
"""
import argparse
from dataclasses import dataclass
import random
from statistics import mean


@dataclass
class VNode:
    cell: str  # the binary prefix of its cell
    machine: int
    items: int


def grown_fleet(rng, vnodes=198, machines=32, founders=16, corpus=3_992_739):
    """A fleet as a ramp of uniform writes leaves it: the largest vnode splits,
    and the new half goes to the remote machine holding the fewest items. The
    spread of the founders and of each split is fitted to the AWS run of
    2026-11-29 (198 vnodes on 32 machines), with the fold bound below."""
    depth = founders.bit_length() - 1
    shares = [rng.uniform(.9, 1.1) for _ in range(founders)]
    fleet = [VNode(format(i, f'0{depth}b'), i % machines, int(corpus*share/sum(shares)))
             for i, share in enumerate(shares)]
    fleet[0].items += corpus - sum(v.items for v in fleet)
    while len(fleet) < vnodes:
        donor = max(fleet, key=lambda v: v.items)
        held = [0]*machines
        for v in fleet:
            held[v.machine] += v.items
        target = min((m for m in range(machines) if m != donor.machine), key=lambda m: held[m])
        given = int(donor.items*rng.uniform(.48, .52))
        fleet.append(VNode(donor.cell + '1', target, given))
        donor.cell, donor.items = donor.cell + '0', donor.items - given
    return fleet


def sibling_pairs(fleet):
    """The pairs that may fold now: two vnodes whose cells are the two halves
    of one parent cell. A vnode facing a half that several vnodes share waits."""
    by_cell = {v.cell: v for v in fleet}
    return [(v, by_cell[v.cell[:-1] + '1']) for v in fleet
            if v.cell.endswith('0') and v.cell[:-1] + '1' in by_cell]


def occupancy(fleet):
    count = {}
    for v in fleet:
        count[v.machine] = count.get(v.machine, 0) + 1
    return count


def donor_of(policy, a, b, count):
    """Which of the pair gives, or None when the policy keeps both."""
    smaller = (a, b) if a.items <= b.items else (b, a)
    if policy == 'smaller':  # the code today
        return smaller[0]
    if a.machine == b.machine:
        # One process less on a machine that stays: nothing is freed.
        return None if policy == 'frees' else smaller[0]
    na, nb = count[a.machine], count[b.machine]
    if na == nb:
        return smaller[0]
    emptier, fuller = (a, b) if na < nb else (b, a)
    if policy == 'frees' and count[emptier.machine] > count[fuller.machine] - 1 and count[emptier.machine] > 1:
        return None
    return emptier


def contract(fleet, policy, bound=270_000, rounds=None):
    """Fold round after round. A survivor waits one window before it may fold
    again, so every pair of a round is chosen from the fleet as the round found
    it. Returns the fleet and one line per round."""
    fleet = [VNode(v.cell, v.machine, v.items) for v in fleet]
    corpus, moved, history = sum(v.items for v in fleet), 0, []
    while rounds is None or len(history) < rounds:
        count, folded, largest = occupancy(fleet), 0, 0
        for a, b in sibling_pairs(fleet):
            if a.items + b.items > bound:
                continue
            donor = donor_of(policy, a, b, count)
            if donor is None:
                continue
            survivor = b if donor is a else a
            moved += donor.items
            largest = max(largest, donor.items)
            survivor.items += donor.items
            survivor.cell = survivor.cell[:-1]
            count[donor.machine] -= 1
            fleet.remove(donor)
            folded += 1
        if not folded:
            break
        history.append(dict(round=len(history) + 1, vnodes=len(fleet),
                            machines=len(occupancy(fleet)), copied=moved/corpus, largest=largest))
    return fleet, history


def pack(fleet, slots):
    """Empty the sparsest machines by moving their vnodes whole to machines
    with a free slot. A machine is emptied entirely or left alone. Returns the
    items moved."""
    moved = 0
    while True:
        count = occupancy(fleet)
        for source in sorted(count, key=lambda m: count[m]):
            room = sum(slots - n for m, n in count.items() if m != source and n < slots)
            if room < count[source]:
                continue
            for v in [v for v in fleet if v.machine == source]:
                target = max((m for m in count if m != source and count[m] < slots), key=lambda m: count[m])
                v.machine = target
                count[target] += 1
                moved += v.items
            break
        else:
            return moved


def run(seeds, slots):
    policies = ['smaller', 'emptier', 'frees']
    rows = {(p, packed): [] for p in policies for packed in (False, True)}
    by_round = {}
    for seed in range(seeds):
        fleet = grown_fleet(random.Random(seed))
        corpus = sum(v.items for v in fleet)
        for policy in policies:
            after, history = contract(fleet, policy)
            copied = history[-1]['copied'] if history else 0
            rows[policy, False].append((len(after), len(occupancy(after)), copied, len(history)))
            extra = pack(after, slots)/corpus
            rows[policy, True].append((len(after), len(occupancy(after)), copied + extra, len(history)))
            if policy == 'smaller':
                for line in history:
                    by_round.setdefault(line['round'], []).append(line)
    return rows, by_round


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--seeds', type=int, default=200)
    parser.add_argument('--slots', type=int, default=5, help='vnodes a machine may hold when packing')
    args = parser.parse_args()
    rows, by_round = run(args.seeds, args.slots)
    print('policy            vnodes machines copied/corpus rounds')
    for (policy, packed), samples in rows.items():
        name = policy + (' + pack' if packed else '')
        columns = [mean(s[i] for s in samples) for i in range(4)]
        print(f'{name:17s} {columns[0]:6.1f} {columns[1]:8.1f} {columns[2]:13.2f} {columns[3]:6.1f}')
    print('\nfolds as today, round by round')
    print('round vnodes machines copied/corpus')
    for number in sorted(by_round):
        lines = by_round[number]
        print(f'{number:5d} {mean(l["vnodes"] for l in lines):6.1f} {mean(l["machines"] for l in lines):8.1f} '
              f'{mean(l["copied"] for l in lines):13.2f}   ({len(lines)} fleets)')


if __name__ == '__main__':
    main()
