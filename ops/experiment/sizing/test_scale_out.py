import unittest
from dataclasses import replace

import scale_out
from scale_out import LOTS, RULE, RUN, UNITS, Policy, run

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


if __name__ == '__main__':
    unittest.main()
