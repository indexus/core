import random
from statistics import mean
import unittest

from contraction import contract, grown_fleet, occupancy, pack, sibling_pairs


def fleets(count=40):
    return [grown_fleet(random.Random(seed)) for seed in range(count)]


class ContractionTest(unittest.TestCase):
    def test_a_fold_conserves_items_and_copies_what_the_donor_held(self):
        for policy in ('smaller', 'emptier', 'frees'):
            with self.subTest(policy=policy):
                fleet = grown_fleet(random.Random(7))
                corpus = sum(v.items for v in fleet)
                after, history = contract(fleet, policy)
                self.assertEqual(sum(v.items for v in after), corpus)
                self.assertEqual(len({v.cell for v in after}), len(after))
                machines = [line['machines'] for line in history]
                self.assertEqual(machines, sorted(machines, reverse=True))
                # Each fold copies at most half of the pair.
                self.assertLessEqual(history[0]['copied'], .5)
                if policy != 'frees':  # nothing that may still fold is left
                    self.assertFalse([1 for a, b in sibling_pairs(after) if a.items + b.items <= 270_000])

    def test_the_model_reproduces_the_aws_run_of_2026_11_29(self):
        # 198 vnodes on 32 machines ended at 18 vnodes after 1.69 corpus copied.
        runs = [contract(fleet, 'smaller') for fleet in fleets()]
        self.assertTrue(15 <= mean(len(after) for after, _ in runs) <= 20)
        self.assertTrue(1.55 <= mean(history[-1]['copied'] for _, history in runs) <= 1.85)

    def test_the_emptier_machine_giving_frees_machines_at_the_same_copy_cost(self):
        today = [contract(fleet, 'smaller') for fleet in fleets()]
        emptier = [contract(fleet, 'emptier') for fleet in fleets()]
        machines = lambda runs: mean(len(occupancy(after)) for after, _ in runs)
        copied = lambda runs: mean(history[-1]['copied'] for _, history in runs)
        self.assertEqual(mean(len(a) for a, _ in today), mean(len(a) for a, _ in emptier))
        self.assertLess(machines(emptier), machines(today)*.6)
        self.assertLess(copied(emptier), copied(today)*1.05)

    def test_the_first_rounds_copy_without_freeing_machines(self):
        histories = [contract(fleet, 'smaller')[1] for fleet in fleets()]
        second = [history[1] for history in histories]
        self.assertGreater(mean(line['copied'] for line in second), .8)
        self.assertGreater(mean(line['machines'] for line in second), 26)

    def test_packing_empties_whole_machines_within_the_slots(self):
        fleet, _ = contract(grown_fleet(random.Random(3)), 'emptier')
        corpus, before = sum(v.items for v in fleet), occupancy(fleet)
        moved = pack(fleet, slots=5)
        count = occupancy(fleet)
        self.assertEqual(sum(v.items for v in fleet), corpus)
        self.assertTrue(moved == 0 or len(count) < len(before))
        # A machine receives only into a free slot, and is emptied or untouched.
        for machine, held in count.items():
            self.assertLessEqual(held, max(5, before[machine]))
            self.assertGreaterEqual(held, before[machine])


if __name__ == '__main__':
    unittest.main()
