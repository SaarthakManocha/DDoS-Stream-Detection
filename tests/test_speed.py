"""Rules of the speed test (T10) on made-up numbers.

Run: docker compose run --rm spark python -m unittest discover -s tests
"""
import os
import sys
import unittest

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import speed_test as test  # noqa: E402
import speed_tools as tools  # noqa: E402


def steady(rate, per_second, seconds=120, behind=0.0):
    """Flows at a fixed rate, scored on the next full second, `behind` seconds later for every second that has passed."""
    sent = 1000 + np.arange(int(rate * seconds)) / per_second
    scored = np.floor(sent) + 1 + behind * (sent - 1000)
    rng = np.random.default_rng(1)
    moments = 1000 + np.arange(seconds) + rng.random(seconds)
    samples = [{"time": float(t), "in_kafka": int((sent <= t).sum()), "scored": int((scored <= t).sum())} for t in moments]
    return {"number": np.arange(len(sent)), "sent": sent, "scored": scored, "samples": samples}


class Rule(unittest.TestCase):
    def test_a_steady_run_passes_and_fits_littles_law(self):
        r = tools.rates(steady(200, 200), 1000, 30, 120, 200)
        self.assertTrue(r["passed"], r)
        self.assertAlmostEqual(r["sent_per_second"], 200, delta=1)
        self.assertAlmostEqual(r["delay_seconds"]["mean"], 0.5, delta=0.01)
        self.assertAlmostEqual(r["little"]["counted_over_calculated"], 1, delta=0.12)

    def test_growing_queue_fails(self):
        r = tools.rates(steady(200, 200, behind=0.05), 1000, 30, 120, 200)
        self.assertIn("waiting flows grow", r["failed_on"])

    def test_flows_scored_after_the_end_still_count(self):
        r = tools.rates(steady(200, 200, behind=0.2), 1000, 30, 120, 200)
        self.assertEqual(r["flows_counted"], 18000)
        self.assertGreater(r["delay_seconds"]["largest"], 20)

    def test_each_part_of_the_rule_alone(self):
        self.assertEqual(tools.verdict(100, 95, 99, 4.9), [])
        self.assertEqual(tools.verdict(100, 94.9, 0, 1), ["sender"])
        self.assertEqual(tools.verdict(100, 100, 100, 1), ["waiting flows grow"])
        self.assertEqual(tools.verdict(100, 100, 0, 5), ["delay"])

    def test_lowest_failing_rate_needs_only_one_bad_run(self):
        self.assertEqual(test.lowest_failing([(100, True), (200, True), (200, False), (400, False)]), 200)
        self.assertIsNone(test.lowest_failing([(100, True)]))


class Parts(unittest.TestCase):
    def test_growth_of_a_line(self):
        self.assertAlmostEqual(tools.growth([10, 11, 12, 14], [5, 7, 9, 13]), 8)

    def test_flows_are_sampled_in_time_order_or_repeated(self):
        few = tools.which(1000, 100, 42)
        self.assertEqual(len(set(few)), 100)
        self.assertTrue((np.diff(few) > 0).all())
        self.assertEqual(tools.which(3, 7, 42).tolist(), [0, 1, 2, 0, 1, 2, 0])

    def test_drain_leaves_the_first_batch_out(self):
        batches = [{"flows": 10, "collected": 100.0}, {"flows": 10, "collected": 101.0}, {"flows": 30, "collected": 102.0}]
        r = tools.drained(batches)
        self.assertEqual((r["flows_counted"], r["seconds"], r["flows_per_second"]), (40, 2.0, 20.0))

    def test_where_time_goes(self):
        batches = [{"batch": i, "flows": 5, "began": i + 0.1, "collected": i + 0.4, "finished": i + 0.5} for i in range(4)]
        progress = [{"batch": i, "flows": 5, "ms": {"triggerExecution": 600}} for i in range(4)]
        stages = [{"batch": i, "task_ms": 800, "cpu_ms": 300, "from": "2026-12-27T07:30:00.900GMT", "to": "2026-12-27T07:30:01.100GMT"} for i in range(4)]
        r = tools.where_time_goes(batches, progress, stages, 1, 3)
        self.assertEqual((r["tasks_seconds_per_batch"], r["tasks_added_up_seconds_per_batch"]), (0.2, 0.8))
        self.assertEqual((r["batches"], r["busy_share"], r["scoring_seconds_per_batch"], r["python_seconds_per_batch"]), (2, 0.6, 0.3, 0.1))

    def test_every_round_holds_every_value_and_the_seed_fixes_the_order(self):
        order = test.plan(test.RATES, 3, 42)
        self.assertEqual(order, test.plan(test.RATES, 3, 42))
        for r in (1, 2, 3):
            self.assertEqual(sorted(v for n, v in order if n == r), test.RATES)

    def test_cores(self):
        self.assertEqual(test.cores({"time": 10, "used": 5}, {"time": 20, "used": 20}), 1.5)


if __name__ == "__main__":
    unittest.main()
