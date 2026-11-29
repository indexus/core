import unittest

from fold_rate import AWS, LOCAL, LOTS, UNITS, contraction, pause, piece, rate


class FoldRateTest(unittest.TestCase):
    def test_the_model_reproduces_the_local_runs_of_2026_11_29(self):
        # One fold of 30 000 one-record zones between two local vnodes:
        # 17.0 s with one lot in flight, 11.6 s with two, 11.2 to 11.8 s beyond.
        self.assertAlmostEqual(rate(LOTS, LOCAL, 1), 30_000/17.0, delta=200)
        self.assertAlmostEqual(rate(LOTS, LOCAL, 2), 30_000/11.6, delta=200)
        self.assertEqual(rate(LOTS, LOCAL, 4), rate(LOTS, LOCAL, 2))

    def test_the_model_reproduces_the_aws_run_of_2026_11_29(self):
        # A fold moved 300 to 500 zones a second; 198 vnodes took 20 min 49 s.
        self.assertTrue(300 <= rate(LOTS, AWS) <= 500)
        self.assertAlmostEqual(contraction(rate(LOTS, AWS), policy='smaller')/60, 20.8, delta=3)

    def test_slow_commits_shrink_the_lots_of_today(self):
        self.assertGreater(piece(LOTS, LOCAL), piece(LOTS, AWS))
        self.assertLess(pause(LOTS, AWS, piece(LOTS, AWS)), 2*LOTS.goal)

    def test_the_model_reproduces_the_local_fold_by_units(self):
        # 30 000 zones in 4.4 to 5.4 s, one unit copied ahead of the cutover.
        self.assertAlmostEqual(rate(UNITS, LOCAL, 2), 30_000/5.0, delta=700)

    def test_units_move_several_times_more_and_pause_writes_under_their_goal(self):
        for place in (LOCAL, AWS):
            self.assertGreater(rate(UNITS, place, 2), 3*rate(LOTS, place))
            self.assertLess(pause(UNITS, place, piece(UNITS, place)), UNITS.goal)
        self.assertGreater(rate(UNITS, AWS, 2), 5*rate(LOTS, AWS))

    def test_the_cool_windows_bound_a_contraction_from_below(self):
        floor = contraction(float('inf'))
        self.assertLess(floor, contraction(rate(UNITS, AWS, 2)))
        self.assertGreater(floor, 7*60)


if __name__ == '__main__':
    unittest.main()
