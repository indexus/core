import unittest
from dataclasses import replace

import scale_out
from scale_out import LOTS, POLICIES, PULL, RUN, UNITS, Policy, run

GIVE = Policy('machines give their excess', **PULL, rate=UNITS, paced=False)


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
        self.assertLessEqual(run(replace(GIVE, rate=LOTS))['sustained'], 8000)

    def test_machines_giving_their_excess_follow_faster_ramps_without_a_queue(self):
        for half in (45, 30, 20):
            scale_out.RAMP = scale_out.PLATEAU = half
            try:
                seconds = 6 * 2 * half
                give = run(GIVE, seconds=seconds)
                asked = run(replace(RUN, rate=UNITS), seconds=seconds)
            finally:
                scale_out.RAMP = scale_out.PLATEAU = 45
            self.assertEqual(give['sustained'], 64000, half)
            self.assertIsNone(give['stop'], half)
            self.assertLessEqual(give['peak_wait'], 25, half)
            self.assertLess(give['vnodes'], asked['vnodes'] if asked['stop'] is None else 200, half)
            if half < 45:
                self.assertIsNotNone(asked['stop'], half)   # one boot at a time does not follow

    def test_each_part_of_the_rule_is_needed(self):
        for change in (dict(boots='one'), dict(seats='one'), dict(lanes='one'), dict(paced=True)):
            self.assertLess(run(replace(GIVE, **change))['sustained'], 64000, change)

    def test_the_policies_of_the_table_run(self):
        self.assertEqual(len([run(p) for p in POLICIES]), len(POLICIES))


if __name__ == '__main__':
    unittest.main()
