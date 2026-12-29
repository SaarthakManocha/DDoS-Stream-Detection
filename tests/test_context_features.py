"""T27 on made-up rows. Run: docker compose run --rm spark python -m unittest discover -s tests"""
import json
import os
import sys
import tempfile
import unittest

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import context_features as c  # noqa: E402

T0 = 1519115280  # 20-02-2018 08:28:00


class Counting(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[2]").config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.spark.conf.set("spark.sql.session.timeZone", "UTC")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def raw(self, files, day):
        with tempfile.TemporaryDirectory() as folder:
            os.makedirs(os.path.join(folder, day))
            for i, text in enumerate(files):
                with open(os.path.join(folder, day, f"{i}.csv"), "w") as f:
                    f.write(text)
            return c.count_windows(c.read_raw(self.spark, folder, day)).set_index(["start", "address"]).sort_index()

    def test_window_of_the_end_and_two_column_orders(self):
        # 1 s after the start of a window; the first flow ends one microsecond before the next window, the second exactly at it.
        first = (" Destination IP, Timestamp, Flow Duration, Total Fwd Packets, Label\n"
                 "v,2018-12-01 10:00:01.000000,8999999,3,BENIGN\nv,2018-12-01 10:00:01.000000,9000000,5,x\n")
        second = (" Timestamp, Destination IP, Total Fwd Packets, Flow Duration, Label\n"
                  "2018-12-01 10:00:10.000000,w,7,1,\n2018-12-01 10:00:11.000000, v ,1,1,x\n")
        got = self.raw([first, second], "01-12")
        start = int(pd.Timestamp("2018-12-01 10:00:00").timestamp())
        self.assertEqual(got[["flows", "packets", "all_flows"]].to_numpy().tolist(), [[1, 3, 1], [2, 6, 3], [1, 7, 3]])
        self.assertEqual([k for k in got.index], [(start, "v"), (start + 10, "v"), (start + 10, "w")])

    def test_other_network_clock_and_bad_values(self):
        text = ("Dst IP,Timestamp,Flow Duration,Tot Fwd Pkts,Label\n"
                "v,20/02/2018 08:28:00,-5,2,Benign\nv,20/02/2018 08:28:01,x,-2,Benign\nv,20/02/2018 01:00:00,0,4,Benign\n")
        got = self.raw([text], "20-02").reset_index()
        self.assertEqual(got["start"].tolist(), [T0, int(pd.Timestamp("2018-02-20 13:00:00").timestamp())])
        self.assertEqual(got[["flows", "packets", "no_duration", "no_packets"]].to_numpy().tolist(), [[2, 2, 2, 1], [1, 4, 0, 0]])

    def test_prepared_and_raw_flows_land_in_the_same_window(self):
        rng = np.random.default_rng(1)
        stamps = pd.Timestamp("2018-12-01 10:00:00") + pd.to_timedelta(rng.integers(0, 60_000_000, 2000), unit="us")
        lasts = rng.integers(0, 120_000_000, 2000)
        lasts[:50] = (10_000_000 - (stamps[:50].microsecond + stamps[:50].second * 1_000_000) % 10_000_000)  # ends exactly at an edge
        text = pd.DataFrame({"timestamp": stamps.strftime("%Y-%m-%d %H:%M:%S.%f"), "to": "v", "d": lasts, "n": 1})
        prepared = self.spark.createDataFrame(text.astype({"d": float, "n": float}))
        as_text = self.spark.createDataFrame(text.astype(str))
        starts = [[r["start"] for r in c.date_flows(x, "01-12", "to", "d", "n").select("start").collect()] for x in (prepared, as_text)]
        exact = ((stamps + pd.to_timedelta(lasts, unit="us")).floor("10s") - pd.Timestamp(0)) // pd.Timedelta(seconds=1)
        self.assertEqual(starts[0], starts[1])
        self.assertEqual(starts[0], list(exact))


class Context(unittest.TestCase):
    counts = pd.DataFrame({"start": [0, 0, 10], "address": ["a", "b", "a"], "flows": [3, 1, 9], "packets": [30.0, 0.0, 9.0], "all_flows": [4, 4, 9]})

    def test_values_keep_the_order_of_the_flows(self):
        got = c.context_of(pd.DataFrame({"start": [10, 0, 0, 0], "address": ["a", "b", "a", "b"]}), self.counts)
        np.testing.assert_allclose(got, [[np.log(10), np.log(10), 1], [np.log(2), 0, 0.25], [np.log(4), np.log(31), 0.75], [np.log(2), 0, 0.25]])

    def test_a_flow_without_a_window_stops(self):
        with self.assertRaises(SystemExit):
            c.context_of(pd.DataFrame({"start": [20], "address": ["a"]}), self.counts)

    def test_no_address_or_label_among_the_columns(self):
        self.assertEqual([len(x) for x in c.SETS.values()], [20, 3, 23])
        self.assertFalse({"destination_ip", "source_ip", "timestamp", "start", "is_attack", "attack"} & set(c.SETS["FC"]))


class Judge(unittest.TestCase):
    def table(self, n=4000):
        """One flow a second. Calm first; then benign flows, a flood of TCP and, near the end, 50 UDP flows."""
        y = np.zeros(n, int)
        y[1000:n:2] = 1
        t = pd.DataFrame({"time": pd.date_range("2018-02-20 09:00", periods=n, freq="s"), "attack": np.where(y, "loichttp", "benign"), "is_attack": y,
                          "protocol": 6.0, "destination_ip": np.where(y == 1, "victim", "other")})
        t.loc[np.flatnonzero(y)[-50:], "protocol"] = 17.0
        t.loc[[1001, 1003], "destination_ip"] = "victim"
        t["start"] = t["time"].astype("int64") // 10**9 // 10 * 10
        for col in c.CONTEXT:
            t[col] = 0.5
        return t

    def test_floods_and_exact_balanced_accuracy(self):
        t = self.table()
        flagged = (t["is_attack"] == 1).to_numpy() & (t["protocol"] == 6).to_numpy()
        flagged[0] = True
        r = c.judge(t, flagged)
        self.assertEqual((r["fp"], r["fn"]), (1, 50))
        self.assertEqual((r["http_flood"], r["udp_flood"]), ({"flows": 1450, "caught": 1450}, {"flows": 50, "caught": 0}))
        self.assertEqual(r["balanced_accuracy"], (1450 / 1500 + 2499 / 2500) / 2)

    def test_whole_day(self):
        t = self.table()
        good, bad = t["is_attack"] * 2.0 - 1, 1 - t["is_attack"] * 2.0
        scores = {m: {"F": {42: bad.to_numpy(), 43: bad.to_numpy()}, "FC": {42: good.to_numpy(), 43: good.to_numpy()}} for m in c.WHICH}
        end = pd.Timestamp("2018-02-20 09:00") + pd.Timedelta(seconds=1000)
        t.loc[[998, 999], "start"] += 100  # two calm flows whose window ends in the flood
        r, test = c.evaluate_day("20-02", t, scores, end)
        self.assertEqual((r["test"]["flows"], r["test"]["calibration_flows"]), (3000, 1000))
        self.assertEqual(r["test"]["calibration_flows_whose_window_ends_in_the_flood"], 2)
        self.assertEqual([r["models"]["xgboost"][n]["usual"]["balanced_accuracy"]["median"] for n in ("F", "FC")], [0.0, 1.0])
        self.assertEqual([r["area_under_the_curve"]["xgboost"][n]["median"] for n in ("F", "FC")], [0.0, 1.0])
        r, _ = c.evaluate_day("03-11", t, scores)
        self.assertEqual(r["test"]["attacked_address"], "victim")
        self.assertEqual(r["models"]["xgboost"]["F"]["usual"]["benign_to_attacked_address"]["flows"],
                         int(((t["is_attack"] == 0) & (t["destination_ip"] == "victim")).iloc[_].sum()))


class Answers(unittest.TestCase):
    def test_a_tie_is_no_win_and_every_seed_counts(self):
        rule = {"flows": 0.9, "packets": 0.8}
        r = c.answers([0.5] * 5, [0.95] * 5, rule, [0.99] * 5, [0.985001] * 5)
        self.assertEqual((r["context_helps"], r["better_than_counting"], r["no_harm"], r["better_counting_rule"]), (True, True, True, "flows"))
        r = c.answers([0.5] * 5, [0.95] * 4 + [0.9], rule, [0.99] * 5, [0.98] * 5)
        self.assertEqual((r["context_helps"], r["better_than_counting"], r["no_harm"], r["seeds_better_than_that_rule"]), (True, False, False, 4))
        self.assertFalse(c.answers([0.95] * 5, [0.96] * 4 + [0.95], rule, [1] * 5, [1] * 5)["context_helps"])

    def test_report_keeps_other_parts(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "r.json")
            c.add_to(path, "raw", "a", 1)
            c.add_to(path, "raw", "b", 2)
            c.add_to(path, "days", {})
            with open(path) as f:
                self.assertEqual(json.load(f), {"raw": {"a": 1, "b": 2}, "days": {}})


if __name__ == "__main__":
    unittest.main()
