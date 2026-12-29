"""Rules of the faster scorer (T25) on made-up numbers. Run: docker compose run --rm spark python -m unittest discover -s tests"""
import os
import sys
import unittest

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import fast_score as fast  # noqa: E402
import fast_test as test  # noqa: E402
import speed_tools as tools  # noqa: E402


def drains(**speeds):
    """V1=([one thread], [four threads]) and so on; what is not named is as fast as V0."""
    v0 = speeds.pop("V0", ([10, 10, 10], [18, 20, 19]))
    return [{"variant": v, "threads": t, "flows_per_second": s, "correct": True}
            for v in test.VARIANTS for t, some in zip((1, 4), speeds.get(v, v0)) for s in some]


class Account(unittest.TestCase):
    def test_everything_there_once(self):
        a = fast.account([2, 0, 1], [1, 0, 1], 3, [0, 1, 1])
        self.assertEqual((a["lost"], a["repeats"], a["different_from_batch"]), (0, 0, 0))
        self.assertTrue(fast.is_correct(a, 3, 3))
        self.assertFalse(fast.is_correct(a, 4, 4))

    def test_repeats_are_allowed_but_counted(self):
        a = fast.account([0, 1, 1, 2, 2], [0, 1, 1, 1, 1], 3, [0, 1, 1])
        self.assertEqual((a["results"], a["scored_once"], a["repeats"], a["repeats_with_another_prediction"]), (5, 3, 2, 0))
        self.assertTrue(fast.is_correct(a, 3, 3))

    def test_lost_changed_and_unknown_flows_are_errors(self):
        lost = fast.account([0, 2], [0, 1], 3, [0, 1, 1])
        changed = fast.account([0, 1, 2, 2], [0, 1, 1, 0], 3, [0, 1, 1])
        unknown = fast.account([0, 1, 2, 7], [0, 1, 1, 1], 3, [0, 1, 1])
        self.assertEqual((lost["lost"], changed["repeats_with_another_prediction"], changed["different_from_batch"], unknown["never_sent"]), (1, 1, 1, 1))
        for a in (lost, changed, unknown):
            self.assertFalse(fast.is_correct(a, 3, 3))


class Times(unittest.TestCase):
    def test_same_speed_as_t10s_function(self):
        batches = [{"flows": n, "collected": t} for n, t in ((20, 100.0), (20, 101.5), (10, 102.0))]
        done = np.concatenate([np.full(b["flows"], b["collected"]) for b in batches])
        got = fast.speed_after(np.random.default_rng(1).permutation(done), 20)
        self.assertEqual(got["flows_per_second"], tools.drained(batches)["flows_per_second"])
        self.assertEqual((got["flows_counted"], got["seconds"]), (30, 2.0))

    def test_results_of_a_batch_need_not_come_together(self):
        done = [1.0, 1.2, 1.4, 2.0, 3.0, 3.4]  # first batch: three flows, there at 1.4
        self.assertEqual(fast.speed_after(done, 3)["flows_per_second"], 1.5)

    def test_time_outside_the_tasks(self):
        progress = [{"batch": i, "flows": n, "ms": {"triggerExecution": ms}} for i, n, ms in ((0, 10000, 9000), (1, 10000, 1000), (2, 10000, 2000), (3, 0, 50))]
        stages = [{"batch": i, "from": "2026-12-29T07:30:00.000GMT", "to": "2026-12-29T07:30:00.500GMT"} for i in range(3)]
        got = fast.batch_times(progress, stages)
        self.assertEqual((got["batches"], got["seconds_per_batch"], got["tasks_seconds_per_batch"]), (2, 1.5, 0.5))
        self.assertEqual((got["outside_tasks_seconds_per_batch"], got["outside_tasks_seconds_per_20000_flows"]), (1.0, 2.0))

    def test_speed_without_the_python_work(self):
        batches = [{"flows": 10, "collected": 1.0, "finished": 1.5}, {"flows": 10, "collected": 3.0, "finished": 3.5}, {"flows": 10, "collected": 5.0, "finished": 9.0}]
        self.assertEqual(fast.without_python(batches), round(20 / 3, 1))

    def test_delays_count_only_the_window(self):
        sent = np.arange(10.0)
        got = fast.delays(sent, sent + np.where(sent < 3, 50, 0.5), 3, 9)
        self.assertEqual((got["flows_counted"], got["median"], got["largest"]), (6, 0.5, 0.5))

    def test_crash_is_the_longest_gap(self):
        self.assertEqual(fast.around_the_gap([1, 2, 3, 23, 24]), {"results_before_the_kill": 3, "seconds_without_results": 20.0})

    def test_place_in_the_topic(self):
        self.assertEqual(fast.place({"topic": "a", "sources": [{"endOffset": {"a": {"0": 5, "1": 7}}}]}), 12)
        self.assertEqual(fast.place({"topic": "a", "sources": [{"endOffset": None}]}), 0)


class Verdict(unittest.TestCase):
    def test_faster_needs_both_conditions(self):
        got = test.judge(drains(V1=([9] * 3, [24, 25, 21]), V2=([9] * 3, [20, 40, 40]), V3=([99] * 3, [21, 22, 23])))
        self.assertEqual([got[v]["verdict"] for v in ("V1", "V2", "V3")], ["faster", "no clear gain", "no clear gain"])
        self.assertEqual(got["V1"]["4_threads"]["times_V0"], round(24 / 19, 3))
        self.assertEqual(test.best(got), "V2")

    def test_exactly_a_quarter_more_is_enough(self):
        got = test.judge(drains(V0=([1] * 3, [16, 20, 20]), V1=([1] * 3, [25, 25, 25])))
        self.assertEqual(got["V1"]["verdict"], "faster")

    def test_a_wrong_variant_is_out_however_fast(self):
        runs = drains(V3=([99] * 3, [99] * 3), V1=([9] * 3, [30] * 3))
        next(r for r in runs if r["variant"] == "V3" and r["threads"] == 1)["correct"] = False
        got = test.judge(runs)
        self.assertEqual((got["V3"]["verdict"], test.best(got)), ("out, not correct", "V1"))
        for r in runs:
            r["correct"] = False
        self.assertIsNone(test.best(test.judge(runs)))

    def test_trade_only_above_two_tenths(self):
        run = lambda v, s: {"variant": v, "delay_seconds": {"median": s}}
        base = [run("V0", s) for s in (0.7, 0.72, 5)]
        self.assertFalse(test.judge_delay(base + [run("V1", s) for s in (0.9, 0.92, 0.1)], "V1")["a_trade"])
        self.assertTrue(test.judge_delay(base + [run("V1", s) for s in (0.93, 0.93, 0.93)], "V1")["a_trade"])

    def test_side_lines(self):
        runs = drains(V2=([10] * 3, [25, 30, 40]), V3=([10] * 3, [45, 60, 50]))
        for r in runs:
            r.update(after_the_first_100000=2 * r["flows_per_second"], flows_per_second_without_python_after_collecting=2 * r["flows_per_second"],
                     batches={"tasks_seconds_per_batch": 1.0, "outside_tasks_seconds_per_batch": 0.5, "flows_per_batch": 50000 if r["variant"] in ("V2", "V3") else 20000})
        got = test.side_lines(runs)["4_threads"]
        self.assertEqual((got["V0"]["outside_tasks_seconds_per_20000_flows"], got["V3"]["tasks_seconds_per_20000_flows"]), (0.5, 0.4))
        self.assertEqual(got["V3_against_V2"], {"ratio_of_medians": round(50 / 30, 3), "slowest_beats_fastest": True})
        self.assertFalse(got["V1_against_V0"]["slowest_beats_fastest"])
        self.assertEqual(got["V0"]["without_python_after_collecting"]["median"], 38)
        self.assertEqual(got["V0"]["python_seconds_per_20000_flows"], round(20000 / 19 - 20000 / 38, 3))

    def test_every_round_holds_all_eight_pairs(self):
        pairs = [(v, t) for v in test.VARIANTS for t in test.THREADS]
        order = test.plan(pairs, 3, 42)
        for r in (1, 2, 3):
            self.assertEqual(sorted(p for n, p in order if n == r), sorted(pairs))


if __name__ == "__main__":
    unittest.main()
