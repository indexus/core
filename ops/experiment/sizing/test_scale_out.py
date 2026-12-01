import unittest
from dataclasses import replace

import scale_out
from scale_out import CORES, LOTS, PEERS, PLACEMENTS, PRESSURE, RULE, RUN, UNITS, WRITE_CORE, Policy, run

CORE = Policy('the rule', **RULE, rate=UNITS)
SEEDS = range(1, 7)


def ramp(policy, half):
    """The run of policy when the load doubles every 2 * half seconds."""
    was = scale_out.RAMP, scale_out.PLATEAU
    scale_out.RAMP = scale_out.PLATEAU = half
    try:
        return run(policy, seconds=6 * 2 * half + 60)
    finally:
        scale_out.RAMP, scale_out.PLATEAU = was


def held(policy, half=45):
    """The last plateau held by policy for each draw of who polls when."""
    return [ramp(replace(policy, seed=seed), half)['sustained'] for seed in SEEDS]


class ScaleOutTest(unittest.TestCase):
    def test_the_model_reproduces_the_runs_of_2026_11_30(self):
        # aws-rem85-final-1130-132532 stopped near 340 s after the 16 000
        # plateau with 17 machines, 22 to 37 sources waiting and 19 to 26
        # vnodes joining; aws-rem85-simple16k-1130-214914 broke down on the
        # same plateau with 13 machines at 277 s. Who gets a seat depends on
        # who asks again first: each draw is a run.
        for seed in SEEDS:
            trace = []
            s = run(replace(RUN, seed=seed), trace=trace)
            self.assertAlmostEqual(s['stop'], 340, delta=30)
            self.assertEqual(s['sustained'], 16000)
            self.assertAlmostEqual(s['machines'], 17, delta=1.5)
            self.assertTrue(18 <= s['peak_wait'] <= 37, s)
            self.assertTrue(19 <= s['peak_join'] <= 30, s)
            at_315 = next(row for row in trace if row[0] == 315)
            self.assertAlmostEqual(at_315[3], 15, delta=1.5)     # machines
            self.assertLessEqual(at_315[7], 3)                   # receiver offers: 0 in the run
            self.assertAlmostEqual(at_315[8], 27, delta=5)       # median CPU of the run: 27 %

    def test_more_machines_or_more_seats_alone_do_not_follow(self):
        for change in (dict(boots='sources'), dict(seats='headroom')):
            self.assertLess(max(held(replace(RUN, **change))), 64000, change)

    def test_the_transfer_rate_decides(self):
        self.assertIn(64000, held(replace(RUN, rate=UNITS)))
        self.assertLessEqual(max(held(replace(CORE, rate=LOTS))), 8000)

    def test_a_seat_to_the_hottest_makes_the_rule_follow_every_draw(self):
        # The seat goes to whoever asks again first: some draws lose a
        # doubling. Given to the hottest vnode, every draw follows.
        first_come = held(CORE)
        self.assertIn(32000, first_come)
        self.assertIn(64000, first_come)
        self.assertEqual(held(replace(CORE, order='hottest')), [64000] * len(SEEDS))
        s = ramp(replace(CORE, order='hottest'), 45)
        self.assertLessEqual(s['machines'], 32)
        self.assertLessEqual(s['vnodes'], 80)
        self.assertLessEqual(s['peak_wait'], 30)

    def test_units_alone_leave_a_queue(self):
        # Every vnode over its write limit asks: three to four times the
        # vnodes and the requests of the rule, for the same load.
        alone, rule = ramp(replace(RUN, rate=UNITS, seed=2), 45), ramp(replace(CORE, order='hottest'), 45)
        self.assertGreater(alone['peak_wait'], 4 * rule['peak_wait'])
        self.assertGreater(alone['vnodes'], 2 * rule['vnodes'])

    def test_each_part_of_the_rule_is_needed(self):
        best = replace(CORE, order='hottest')
        for part in (dict(boots='one'), dict(paced=True)):
            self.assertLess(ramp(replace(best, **part), 45)['sustained'], 64000, part)
        # Asking on a cool machine holds as well, with 70 % more vnodes and
        # three times the requests.
        every = ramp(replace(best, ask='vnode'), 45)
        rule = ramp(best, 45)
        self.assertGreater(every['vnodes'], 1.5 * rule['vnodes'])
        self.assertGreater(every['peak_wait'], 2.5 * rule['peak_wait'])

    def test_a_doubling_in_60_seconds_needs_two_transfers_out(self):
        best = replace(CORE, order='hottest')
        self.assertLess(ramp(best, 30)['sustained'], 64000)
        self.assertEqual(ramp(replace(best, lanes=2), 30)['sustained'], 64000)

    def test_the_rule_needs_units_to_ask_less(self):
        # Asking only on a hot machine, with lots: fewer joins, each too slow.
        self.assertLess(max(held(replace(CORE, rate=LOTS))), min(held(RUN)))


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
        # takes 2.6 times, at 40 000 writes/s as at 2 560 000 (3 times from
        # two machines, which become six).
        for g in grown:
            self.assertTrue(1.75 <= g <= 3, grown)
        self.assertLess(max(grown) - min(grown), .7, grown)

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
