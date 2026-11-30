import unittest
from dataclasses import replace

import scale_out
from scale_out import CORES, LOTS, PEERS, PLACEMENTS, PRESSURE, RULE, RUN, UNITS, WRITE_CORE, Policy, run

CORE = Policy('the rule', **RULE, rate=UNITS)


def ramp(policy, half):
    """The run of policy when the load doubles every 2 * half seconds."""
    was = scale_out.RAMP, scale_out.PLATEAU
    scale_out.RAMP = scale_out.PLATEAU = half
    try:
        return run(policy, seconds=6 * 2 * half + 60)
    finally:
        scale_out.RAMP, scale_out.PLATEAU = was


class ScaleOutTest(unittest.TestCase):
    def test_the_model_reproduces_the_run_of_2026_11_30(self):
        # aws-rem85-final-1130-132532: the guard stopped the ramp near 340 s,
        # after the 16 000 plateau, with 17 machines, 22 to 37 sources
        # waiting and 19 to 26 vnodes joining. The model has more vnodes
        # than the run (76 for 57).
        trace = []
        s = run(RUN, trace=trace)
        self.assertAlmostEqual(s['stop'], 340, delta=20)
        self.assertEqual(s['sustained'], 16000)
        self.assertAlmostEqual(s['machines'], 17, delta=1)
        self.assertTrue(22 <= s['peak_wait'] <= 37, s)
        self.assertTrue(19 <= s['peak_join'] <= 30, s)
        at_315 = next(row for row in trace if row[0] == 315)
        self.assertEqual(at_315[3], 15)                      # machines, as the run
        self.assertEqual(at_315[7], 0)                       # no receiver offer left
        self.assertAlmostEqual(at_315[8], 27, delta=5)       # median CPU of the run: 27 %

    def test_more_machines_or_more_seats_alone_do_not_follow(self):
        for change in (dict(boots='sources'), dict(seats='headroom')):
            self.assertLessEqual(run(replace(RUN, **change))['sustained'], 16000, change)

    def test_the_transfer_rate_decides(self):
        self.assertEqual(run(replace(RUN, rate=UNITS))['sustained'], 64000)
        self.assertLessEqual(run(replace(CORE, rate=LOTS))['sustained'], 8000)

    def test_the_rule_follows_a_doubling_in_90_seconds_with_few_requests(self):
        s = ramp(CORE, 45)
        self.assertIsNone(s['stop'])
        self.assertEqual(s['sustained'], 64000)
        self.assertLessEqual(s['machines'], 32)
        self.assertLessEqual(s['vnodes'], 80)
        self.assertLessEqual(s['peak_wait'], 30)

    def test_units_alone_follow_with_a_queue_and_only_the_slowest_ramp(self):
        # Every vnode over its write limit asks: 200 requests wait and the
        # vnodes are three times as many, for the same load.
        alone = replace(RUN, rate=UNITS)
        s = ramp(alone, 45)
        self.assertEqual(s['sustained'], 64000)
        self.assertGreater(s['peak_wait'], 150)
        self.assertGreater(s['vnodes'], 2 * ramp(CORE, 45)['vnodes'])
        self.assertLess(ramp(alone, 30)['sustained'], 64000)

    def test_each_part_of_the_rule_is_needed(self):
        for part in (dict(ask='vnode'), dict(boots='one'), dict(paced=True)):
            self.assertLess(ramp(replace(CORE, **part), 45)['sustained'], 64000, part)

    def test_what_the_rule_does_not_reach(self):
        # One transfer out of a machine needs 2 500 zones a second, and does
        # not follow a doubling in 60 s or 40 s. Two transfers out do, and
        # hold from the 2 000 zones a second measured in process.
        self.assertLess(run(replace(CORE, rate=2000))['sustained'], 64000)
        self.assertEqual(run(replace(CORE, rate=2500))['sustained'], 64000)
        for half in (30, 20):
            self.assertLess(ramp(CORE, half)['sustained'], 64000, half)
            self.assertEqual(ramp(replace(CORE, lanes=2), half)['sustained'], 64000, half)
        self.assertEqual(run(replace(CORE, rate=2000, lanes=2))['sustained'], 64000)


class PeersTest(unittest.TestCase):
    """PEER-SCALE: no provisioner, each machine acts on what it measures and
    on what its gossip partners told it."""

    def test_peers_follow_the_ramp_of_2026_11_30_whatever_their_partners(self):
        for seed in range(1, 6):
            s = run(Policy('peers', **PEERS, rate=UNITS, seed=seed), cap=None)
            self.assertIsNone(s['stop'], seed)
            self.assertEqual(s['sustained'], 64000, seed)
            self.assertLessEqual(s['machines'], 36, seed)       # the provisioner's rule: 30
            self.assertLessEqual(s['peak_wait'], 10, seed)      # the provisioner's rule: 23

    def test_a_fleet_at_rest_does_nothing_at_any_size(self):
        for scale in (1, 8, 512):                               # 5 000, 40 000 and 2 560 000 writes/s
            s = run(Policy('peers', **PEERS, rate=UNITS), seconds=200, scale=scale, levels=[5000 * scale] * 2, cap=None)
            self.assertEqual((s['machines'], s['vnodes'], s['peak_wait'], s['stop']), (2 * scale, 4 * scale, 0, None), scale)

    def test_a_doubling_is_followed_the_same_way_at_any_size(self):
        grown = []
        for scale in (1, 8, 512):
            trace = []
            s = run(Policy('peers', **PEERS, rate=5000), seconds=300, trace=trace, scale=scale,
                    levels=[5000 * scale, 10000 * scale], cap=None)
            self.assertIsNone(s['stop'], scale)
            self.assertGreaterEqual(min(row[2] for row in trace), .99, scale)      # writes acknowledged
            self.assertLessEqual(trace[-1][9], 55, scale)                          # hottest machine at the end, %
            grown.append(s['machines'] / (2 * scale))
        # The load needs 1.75 times the machines; the fleet looks ahead and
        # takes 2 to 2.5 times, at 5 000 writes/s as at 2 560 000.
        for g in grown:
            self.assertTrue(1.75 <= g <= 2.6, grown)
        self.assertLess(max(grown) - min(grown), .6, grown)

    def test_peers_climb_ten_doublings_where_the_provisioner_stops(self):
        levels = [2000 * 2 ** i for i in range(11)]                                # 2 000 to 2 048 000 writes/s
        was = scale_out.RAMP, scale_out.PLATEAU
        scale_out.RAMP = scale_out.PLATEAU = 45
        try:
            trace = []
            s = run(Policy('peers', **PEERS, rate=5000), seconds=90 * len(levels), trace=trace, levels=levels, cap=None)
            needed = levels[-1] * WRITE_CORE / (CORES * PRESSURE)
            self.assertIsNone(s['stop'])
            self.assertEqual(s['sustained'], levels[-1])
            self.assertGreaterEqual(min(row[2] for row in trace), .99)
            self.assertLessEqual(s['machines'], 1.5 * needed)
            self.assertLessEqual(s['vnodes'], 5 * s['machines'])
            # The rule of the core holds as far when its provisioner places
            # without a pause; one launch batch every two seconds stops it.
            paused = run(Policy('core', **RULE, rate=5000, lanes=0, placements=PLACEMENTS), seconds=90 * len(levels), levels=levels, cap=None)
            self.assertLessEqual(paused['sustained'], 256000)
        finally:
            scale_out.RAMP, scale_out.PLATEAU = was


if __name__ == '__main__':
    unittest.main()
