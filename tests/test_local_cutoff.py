"""T26 on made-up rows. Run: docker compose run --rm spark python -m unittest discover -s tests"""
import argparse
import os
import sys
import tempfile
import unittest

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import detector as d  # noqa: E402
import final_detector as final  # noqa: E402
import local_cutoff as lc  # noqa: E402


def day(n=20000, calm=0, seed=0):
    """Benign and attack flows, one a second, in shuffled file order. The first `calm` of them are benign."""
    rng = np.random.default_rng(seed)
    y = (rng.random(n) < 0.5).astype(int)
    y[:calm] = 0
    kind = np.where(y == 0, "benign", np.where(np.arange(n) < n // 4, "early", "late"))
    table = pd.DataFrame({"time": pd.date_range("2018-02-20 09:00", periods=n, freq="s"), "attack": kind, "is_attack": y})
    table = table.sample(frac=1, random_state=seed).reset_index(drop=True)
    return table, rng.normal(size=n) + 6 * table["is_attack"].to_numpy()


class Split(unittest.TestCase):
    def test_first_tenth_of_benign_flows(self):
        table, _ = day()
        calibration, test, left = lc.split(table)
        attack = table["is_attack"].to_numpy() == 1
        self.assertEqual(len(calibration), (~attack).sum() // 10)
        self.assertFalse(attack[calibration].any())
        self.assertTrue(attack[left].all())
        self.assertEqual(sorted([*calibration, *test, *left]), list(range(len(table))))  # every flow once
        end = table["time"].iloc[calibration].max()
        self.assertTrue((table["time"].iloc[test] > end).all())
        self.assertTrue((table["time"].iloc[left] <= end).all())
        self.assertTrue(table["time"].iloc[calibration].is_monotonic_increasing)

    def test_calm_period(self):
        table, _ = day(calm=2000)
        end = pd.Timestamp("2018-02-20 09:00") + pd.Timedelta(seconds=2000)
        calibration, test, left = lc.split(table, end)
        self.assertEqual((len(calibration), len(test), len(left)), (2000, 18000, 0))
        self.assertTrue((table["time"].iloc[calibration] < end).all())
        with self.assertRaises(SystemExit):
            lc.split(table, end + pd.Timedelta(seconds=60))

    def test_same_second_keeps_file_order(self):
        table = pd.DataFrame({"time": pd.to_datetime(["2018-02-20 09:00:00"] * 40), "attack": "benign", "is_attack": 0})
        self.assertEqual(list(lc.split(table, pd.Timestamp("2018-02-20 09:00:01"))[0]), list(range(40)))

    def test_clock_of_20_02(self):
        got = lc.event_time("20-02", pd.Series(["20/02/2018 01:14:18", "20/02/2018 08:27:59", "20/02/2018 08:28:00", "20/02/2018 12:59:59"]))
        self.assertEqual([str(t.time()) for t in got], ["13:14:18", "20:27:59", "08:28:00", "12:59:59"])
        self.assertEqual({(t.month, t.day) for t in got}, {(2, 20)})

    def test_mixed_in_flows(self):
        pool = np.arange(5000, 9000)
        one, five = (lc.mixed(np.arange(1000), pool, s) for s in (0.01, 0.05))
        self.assertAlmostEqual(len(one) / (1000 + len(one)), 0.01, places=3)
        self.assertAlmostEqual(len(five) / (1000 + len(five)), 0.05, places=3)
        self.assertTrue(set(one) < set(five) <= set(pool))
        with self.assertRaises(SystemExit):
            lc.mixed(np.arange(1000), pool[:5], 0.05)

    def test_tenths_hold_every_later_benign_flow_once(self):
        table, _ = day()
        _, test, _ = lc.split(table)
        parts = lc.tenths(table, test)
        benign = test[table["is_attack"].to_numpy()[test] == 0]
        self.assertEqual(sorted(np.concatenate(parts)), sorted(benign))
        self.assertTrue(table["time"].iloc[np.concatenate(parts)].is_monotonic_increasing)


class Evaluate(unittest.TestCase):
    def report(self, calm_end=None, calm=0, drift=False):
        table, score = day(calm=calm)
        models = ["winner", *lc.PAPER_MODELS]
        scores = {m: {s: score + 0.001 * s for s in (42, 43)} for m in models}
        old = {m: {42: -1.0, 43: -1.0} for m in models}
        return table, score, lc.evaluate_day(table, scores, old, calm_end, drift)

    def test_known_answer(self):
        table, score, r = self.report(drift=True)
        calibration, test, left = lc.split(table)
        limit = d.cutoff_for(score[calibration])
        attack = table["is_attack"].to_numpy() == 1
        new, old = (r["models"]["svm"][c]["seeds"][0] for c in ("new", "old"))
        self.assertEqual(new["fp"], (score[test][~attack[test]] > limit).sum())
        self.assertEqual(new["fn"], (score[test][attack[test]] <= limit).sum())
        self.assertEqual(old["fp"] + old["tn"], new["fp"] + new["tn"])  # the same test flows
        self.assertLessEqual(new["share_of_calibration_flagged"], 0.005)
        few = r["models"]["svm"]["new_100"]
        highest = score[calibration[:100]].max()
        self.assertEqual(few["fp"]["lowest"], (score[test][~attack[test]] > highest).sum())
        self.assertEqual(sum(r["attack_flows_left_out"].values()), len(left))
        self.assertEqual(r["test_without_mixed_in_flows"], r["test"]["by_type"])
        self.assertEqual(r["models"]["svm"]["clean"]["fp"], r["models"]["svm"]["new"]["fp"])
        self.assertAlmostEqual(np.mean(r["models"]["svm"]["old"]["false_alarm_rate_per_tenth"]), old["fp"] / (old["fp"] + old["tn"]), delta=0.002)

    def test_attack_flows_in_the_calm_period_raise_the_cut_off(self):
        end = pd.Timestamp("2018-02-20 09:00") + pd.Timedelta(seconds=2000)
        _, _, r = self.report(end, calm=2000)
        svm = r["models"]["svm"]
        self.assertGreater(svm["mixed_0.05"]["fn"]["median"], svm["mixed_0.01"]["fn"]["median"])
        self.assertGreater(svm["mixed_0.01"]["fn"]["median"], svm["clean"]["fn"]["median"])
        gone = r["test"]["flows"] - sum(r["test_without_mixed_in_flows"].values())
        self.assertEqual(gone, r["mixed_in"]["0.05"]["attack_flows"])

    def test_best_of_the_paper_is_picked_for_each_cut_off(self):
        def model(old, new, balanced):
            cut = lambda pairs, b: {"seeds": [{"fp": p, "fn": n} for p, n in pairs], "balanced_accuracy": {"median": b}}
            return {"old": cut(old, balanced[0]), "new": cut(new, balanced[1])}
        poor = model([(90, 90)] * 2, [(90, 90)] * 2, (0.5, 0.5))
        models = {"winner": model([(50, 5)] * 2, [(5, 5)] * 2, (0.8, 0.95)), **{m: poor for m in lc.PAPER_MODELS},
                  "svm": model([(10, 10)] * 2, [(20, 20)] * 2, (0.9, 0.8)), "xgboost": model([(30, 30)] * 2, [(4, 9)] * 2, (0.7, 0.96))}
        got = lc.verdicts(models)
        self.assertEqual((got["against_old_cut_offs"]["papers_best"], got["against_old_cut_offs"]["verdict"]), ("svm", "better"))
        self.assertEqual((got["against_new_cut_offs"]["papers_best"], got["against_new_cut_offs"]["verdict"]), ("xgboost", "trade"))

    def test_wrong_model_is_noticed(self):
        table, score = day(1000)
        right = final.count(table, score > 3)
        lc.check("x", 42, table, score > 3, right)
        with self.assertRaises(SystemExit):
            lc.check("x", 42, table, score > 2, right)

    def test_ranking_uses_the_test_flows_and_changes_nothing_else(self):
        import json
        from unittest import mock
        table, score = day(calm=2000)
        end = table["time"].min() + pd.Timedelta(seconds=2000)
        _, test, _ = lc.split(table, end)
        reverse = score.copy()
        reverse[test] = -np.where(table["is_attack"].to_numpy()[test] == 1, 1.0, 0.0)  # every attack below every normal flow
        scores = {"svm": {42: score, 43: score}, "winner": {42: reverse, 43: reverse}}
        with tempfile.TemporaryDirectory() as folder:
            args = argparse.Namespace(report=folder + "/r.json")
            before = {"calm_period_ends": f"20-02 {end.time()}, from x", "date": "2026-12-28", "days": {"a": 1}}
            with open(args.report, "w") as f:
                json.dump(before, f)
            with mock.patch.object(lc, "saved_scores", return_value=scores), mock.patch.object(lc, "load_day", return_value=table):
                lc.ranking(args)
            with open(args.report) as f:
                after = json.load(f)
        got = after.pop("ranking")["days"]["20-02"]
        self.assertEqual(after, before)
        self.assertGreater(got["svm"]["median"], 0.99)
        self.assertEqual(got["winner"]["median"], 0.0)

    def test_udp_flood_is_judged_apart(self):
        table = pd.DataFrame({"is_attack": [1, 1, 1, 0, 1], "protocol": [17, 17, 6, 17, 6]})
        scores = {"svm": {42: np.array([1.0, -1, 5, 9, 0]), 43: np.array([1.0, 1, 5, 9, 0])}}
        got = lc.udp_of_day(table, scores, {"svm": {42: 0.0, 43: 0.0}})
        self.assertEqual(got["flows_in_the_sample"], {"udp_flood": 2, "http_flood": 2})
        self.assertEqual(got["models"]["svm"]["udp_flood"], {"caught": {"median": 1.5, "lowest": 1, "highest": 2, "seeds": {"42": 1, "43": 2}}, "median_recall": 0.75})
        self.assertEqual(got["models"]["svm"]["http_flood"]["caught"]["seeds"], {"42": 1, "43": 1})

    def test_figure_copes_with_zero(self):
        import json
        _, _, r = self.report()
        r["models"]["winner"]["new"]["fn"]["median"] = 0
        with tempfile.TemporaryDirectory() as folder:
            args = argparse.Namespace(report=folder + "/r.json", figure=folder + "/f/f.png")
            with open(args.report, "w") as f:
                json.dump({"days": {"03-11": r, "20-02": r}}, f)
            lc.figure(args)
            self.assertGreater(os.path.getsize(args.figure), 10000)


class SparkScores(unittest.TestCase):
    def test_score_above_zero_is_sparks_answer_for_all_five(self):
        from pyspark.ml.functions import vector_to_array
        import paper_models
        rng = np.random.default_rng(1)
        y = (rng.random(600) < 0.6).astype(int)
        columns = ["a", "b", "c"]
        table = pd.DataFrame(rng.normal(size=(600, 3)) + 0.8 * y[:, None], columns=columns).assign(is_attack=y, weight=1.0)
        spark = final.spark_session("test")
        rows = spark.createDataFrame(table).cache()
        ready = paper_models.preparation(columns).fit(rows).transform(rows)
        raw = vector_to_array("rawPrediction")
        for name in lc.PAPER_MODELS:
            got = paper_models.six_models(42)[name].fit(ready).transform(ready).select("prediction", (raw[1] - raw[0]).alias("score")).toPandas()
            np.testing.assert_array_equal(got["score"] > 0, got["prediction"] == 1, err_msg=name)
            self.assertGreater(got["score"].nunique(), 20, name)
        spark.stop()


if __name__ == "__main__":
    unittest.main()
