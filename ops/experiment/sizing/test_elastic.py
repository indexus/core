"""What docs/design/elasticity-from-first-principles.md rests on.

    python3 -m pytest -q ops/experiment/sizing/test_elastic.py
"""
import unittest

import elastic as e

SEEDS = (1, 2, 3)


def runs(policy, prof='bench90', top=64000, consts=None, **over):
    saved = {k: getattr(e, k) for k in (consts or {})}
    for k, v in (consts or {}).items():
        setattr(e, k, v)
    try:
        return [e.simulate(policy, prof, top, seed=s, **over) for s in SEEDS]
    finally:
        for k, v in saved.items():
            setattr(e, k, v)


def held(rs):
    return sum(r['broke'] is None for r in rs)


class Calibration(unittest.TestCase):
    def test_main_breaks_where_the_runs_broke(self):
        # aws-rem85: 276 s and about 330 s, both before 32 000 writes/s
        for r in runs('main', top=32000):
            self.assertIsNotNone(r['broke'])
            self.assertTrue(230 <= r['broke'] <= 340, r['broke'])

    def test_pacing_hot_donors_is_what_breaks_main_first(self):
        paced = runs('main', top=32000)
        free = runs('main', top=32000, pace=1.0)
        self.assertGreater(min(r['broke'] for r in free), max(r['broke'] for r in paced) + 50)


class Mechanisms(unittest.TestCase):
    def test_writes_first_holds_where_copy_then_cut_over_breaks(self):
        self.assertEqual(held(runs('peer-pre')), 0)
        self.assertEqual(held(runs('peer')), len(SEEDS))

    def test_a_receiver_must_pass_on_what_it_is_still_receiving(self):
        self.assertEqual(held(runs('peer', top=1e6, relay=False)), 0)
        self.assertEqual(held(runs('peer', top=1e6)), len(SEEDS))

    def test_one_copy_lane_moves_less_than_two_for_the_same_result(self):
        one, two = runs('peer'), runs('peer-2lanes')
        self.assertEqual(held(one), held(two))
        self.assertLess(max(r['moved'] for r in one), min(r['moved'] for r in two))
        self.assertLess(max(r['machines'] for r in one), min(r['machines'] for r in two))


class Granularity(unittest.TestCase):
    def test_fixed_ranges_break_cut_ranges_hold(self):
        self.assertEqual(held(runs('peer', top=1e6, carve=False, initial_ranges=16)), 0)
        self.assertEqual(held(runs('peer', top=1e6, initial_ranges=16)), len(SEEDS))

    def test_the_count_of_ranges_does_not_matter_once_they_can_be_cut(self):
        for n in (1, 64):
            self.assertEqual(held(runs('peer', top=1e6, initial_ranges=n)), len(SEEDS))

    def test_one_writer_per_machine_is_not_enough(self):
        self.assertEqual(held(runs('peer', top=1e6, vnodes=1)), 0)
        self.assertEqual(held(runs('peer', top=1e6, vnodes=2)), len(SEEDS))


class Growth(unittest.TestCase):
    def test_doubling_every_30_s_outruns_a_20_s_boot(self):
        self.assertEqual(held(runs('peer', 'double30')), 0)
        self.assertEqual(held(runs('peer', 'double60')), len(SEEDS))

    def test_the_doubling_it_holds_scales_with_the_boot(self):
        slow = {'BOOT': 100}
        self.assertEqual(held(runs('peer', 'double180', consts=slow)), 0)
        self.assertEqual(held(runs('peer', 'double180', consts={'BOOT': 60})), len(SEEDS))

    def test_slower_growth_holds_with_the_same_rule(self):
        for prof in ('double180', 'double300', 'linear1800'):
            self.assertEqual(held(runs('peer', prof)), len(SEEDS), prof)


class Levels(unittest.TestCase):
    def test_graded_holds_where_strict_copy_breaks(self):
        self.assertEqual(held(runs('peer-pre')), 0)
        self.assertEqual(held(runs('graded')), len(SEEDS))

    def test_a_faster_copy_makes_the_strict_level_enough(self):
        fast = {'COPY_RATE': 10000}
        self.assertEqual(held(runs('peer-pre', consts=fast)), len(SEEDS))
        slow = max(r['degraded'] for r in runs('graded'))
        quick = max(r['degraded'] for r in runs('graded', consts={'COPY_RATE': 30000}))
        self.assertLess(quick, 0.03)
        self.assertLess(quick, slow / 5)

    def test_graded_degrades_fewer_writes_than_rights_first_always(self):
        g = sorted(r['degraded'] for r in runs('graded'))[1]
        p = sorted(r['degraded'] for r in runs('peer'))[1]
        self.assertLess(g, p)



class LinearRunsOf20261201(unittest.TestCase):
    """Fitted on aws-rem85-l50-unpaced-1201-131843 and its control."""

    def test_main_reproduces_the_control_and_the_variant(self):
        paced = runs('main-vnode', 'slope50', consts=e.L50, **e.VNODE_L50)
        load = e.profile('slope50', 64000)[0]
        for r in paced:   # the control stopped at 21 650
            self.assertTrue(20000 <= load(r['broke']) <= 25000, load(r['broke']))
        for r in runs('main-vnode-unpaced', 'slope50', consts=e.L50, **e.VNODE_L50):
            snap = r['snaps'][20000]   # the run: skew 3.3, 33 % of the space on two hosts
            self.assertGreater(snap['skew'], 2.5)
            self.assertGreater(snap['top2'], 0.25)
            self.assertGreater(load(r['broke']), 28000)

    def test_hosts_that_shed_grain_by_grain_hold_both_slopes(self):
        for slope in ('slope50', 'slope100'):
            self.assertEqual(held(runs('peer-lots', slope, consts=e.L50)), len(SEEDS))

    def test_large_cut_overs_are_worse_than_main_at_this_copy_rate(self):
        load = e.profile('slope50', 64000)[0]
        pre = max(load(r['broke']) for r in runs('peer-pre', 'slope50', consts=e.L50))
        main = min(load(r['broke']) for r in runs('main-vnode', 'slope50', consts=e.L50, **e.VNODE_L50))
        self.assertLess(pre, main)


class ProvisionerRunsOf20261201(unittest.TestCase):
    """Fitted on aws-rem85-shed-*-1201-152047 and aws-rem85-hot-first-*-1201-16*."""

    def test_the_provisioner_breaks_where_the_runs_broke(self):
        load = e.profile('slope50', 64000)[0]
        for pol in ('prov', 'prov-hot'):   # the runs: 13 900 to 22 850
            broke = sorted(load(r['broke']) for r in runs(pol, 'slope50', consts=e.PROV_1520))
            self.assertTrue(10000 <= broke[1] <= 30000, (pol, broke))

    def test_spare_machines_end_the_wait_and_hold_100(self):
        base = runs('prov-hot', 'slope50', consts=e.PROV_1520)
        fixed = runs('prov-fixed', 'slope50', consts=e.PROV_1520)
        self.assertLess(max(r['early_wait'] for r in fixed), min(r['early_wait'] for r in base))
        for slope in ('slope50', 'slope100'):
            self.assertEqual(held(runs('prov-fixed', slope, consts=e.PROV_1520)), len(SEEDS))

    def test_relief_by_load_alone_does_not_hold(self):
        self.assertEqual(held(runs('prov-hot', 'slope50', consts=e.PROV_1520, relief='load')), 0)

    def test_copies_first_cannot_follow_200_births_at_the_receiver_can(self):
        self.assertLess(held(runs('prov-fixed', 'slope200', consts=e.PROV_1520)), len(SEEDS))
        self.assertEqual(held(runs('prov-births', 'slope200', consts=e.PROV_1520)), len(SEEDS))

    def test_a_lean_fleet_follows_the_load_once_zones_are_born_at_the_receiver(self):
        lean = {**e.PROV_1520, 'TARGET': 0.5}
        for slope in ('slope50', 'slope200'):
            rs = runs('prov-lean', slope, consts=lean)
            self.assertEqual(held(rs), len(SEEDS))
            self.assertLess(max(r['snaps'][8000]['hosts'] for r in rs), 15)
        coded = runs('prov-fixed', 'slope50', consts=e.PROV_1520)
        self.assertGreater(min(r['snaps'][8000]['hosts'] for r in coded), 30)   # the run: 40 at 8 700

    def test_copies_first_follow_the_load_once_splits_are_spread(self):
        # section 18: the run of 17:37 had its 40 hosts at 8 700 writes/s
        for prof in ('slope50', 'bench90'):
            rs = runs('prov-steady', prof, consts=e.PROV_1520)
            self.assertEqual(held(rs), len(SEEDS), prof)
            self.assertLess(max(r['snaps'][8000]['hosts'] for r in rs), 16, prof)
            self.assertLess(max(r['snaps'][20000]['hosts'] for r in rs), 33, prof)

    def test_one_threshold_for_all_vnodes_splits_in_waves(self):
        rs = runs('prov-steady', 'slope50', consts=e.PROV_1520, jitter=0)
        self.assertGreater(min(r['snaps'][20000]['hosts'] for r in rs), 36)

if __name__ == '__main__':
    unittest.main()


class SteadyRunsOf20261202(unittest.TestCase):
    """The runs of 2026-12-02: busy donors and the control plane (section 20)."""

    def run_ramp(self, ramp, seed, **over):
        saved = {k: getattr(e, k) for k in e.STEADY_1202}
        try:
            for k, v in e.STEADY_1202.items():
                setattr(e, k, v)
            pol = e.Policy(**{**e.POLICIES['prov-steady'].__dict__, **e.STEADY_1202_POLICY, **over})
            off = lambda t: min(32000, 2000 + 30000 * max(0, t - 60) / ramp)
            s = e.Sim(pol, off, seed=seed)
            s.spawn(0)
            hot, control = [], []
            while s.t < 60 + ramp + 60:
                s.step()
                if off(s.t) >= 13000:
                    hot.append(sum(m.cpu > 0.9 for m in s.machines if m.ready <= s.t and m.id != 0))
                    control.append(s.machines[0].cpu)
            return s, sum(hot) / len(hot), sum(control) / len(control)
        finally:
            for k, v in saved.items():
                setattr(e, k, v)

    def test_busy_donors_and_the_control_machine_stay_hot_as_on_aws(self):
        s, hot, control = self.run_ramp(600, 3)
        self.assertIsNone(s.broke)
        self.assertGreaterEqual(hot, 2)            # AWS: 4 to 8 hosts over 90 %
        self.assertGreater(control, 0.9)           # AWS: machine 0 at 100 % with 524 writes/s

    def test_a_control_host_keeps_to_its_control_plane_and_holds(self):
        s, hot, control = self.run_ramp(150, 1, control_host=True)
        self.assertIsNone(s.broke)
        self.assertLess(control, 0.75)

    def test_early_relief_with_a_control_host_leaves_few_hosts_hot(self):
        s, hot, control = self.run_ramp(600, 2, control_host=True, host_relief=0.45)
        self.assertIsNone(s.broke)
        self.assertLess(hot, 0.5)
