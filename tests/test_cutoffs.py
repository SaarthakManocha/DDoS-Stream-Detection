"""Run: docker compose run --rm spark python -m unittest discover -s tests -v"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from cutoffs import at_most  # noqa: E402


class Cutoffs(unittest.TestCase):
    labels = [1, 1, 0, 1, 0, 0]
    scores = [.9, .8, .8, .6, .4, .1]

    def test_equal_scores_are_never_split(self):
        # 0.8 is shared by an attack and a benign flow, so it cannot be used without a false alarm.
        r = at_most(self.labels, self.scores, 0.3)
        self.assertEqual((r["cut_off"], r["false_alarms"], r["missed_attacks"]), (0.9, 0, 2))

    def test_lowest_allowed_cut_off_is_used(self):
        r = at_most(self.labels, self.scores, 1 / 3)
        self.assertEqual((r["cut_off"], r["false_alarms"], r["missed_attacks"]), (0.6, 1, 0))

    def test_benign_flows_at_the_top_score(self):
        r = at_most([1, 0, 0], [1.0, 1.0, 0.0], 0.1)
        self.assertEqual((r["cut_off"], r["missed_attacks"]), (None, 1))


if __name__ == "__main__":
    unittest.main()
