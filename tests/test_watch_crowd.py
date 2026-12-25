"""Run: docker compose run --rm spark python -m unittest discover -s tests -v"""
import json
import os
import sys
import tempfile
import unittest

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import compare_rules  # noqa: E402
import watch_crowd as c  # noqa: E402

T0 = 1519115280  # 20-02-2018 08:28:00


class WatchCrowd(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.spark.conf.set("spark.sql.session.timeZone", "UTC")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def flows(self, rows):
        """rows: (seconds after T0, address, is_attack, how many)"""
        data = [(float(T0 + s), a, "6", y) for s, a, y, n in rows for _ in range(n)]
        return (self.spark.createDataFrame(data, "t double, address string, protocol string, is_attack int")
                .select(F.col("t").cast("timestamp").alias("time"), "address", "protocol", "is_attack"))

    def test_twelve_hour_clock(self):
        stamps = ["08:27:59", "08:28:00", "12:59:59", "01:14:17", "07:59:59"]
        df = self.spark.createDataFrame([(f"20/02/2018 {s}",) for s in stamps], ["timestamp"])
        got = [str(r[0])[11:] for r in df.select(c.event_time("20-02").cast("string")).collect()]
        self.assertEqual(got, ["20:27:59", "08:28:00", "12:59:59", "13:14:17", "19:59:59"])

    def test_empty_windows_count_as_zero(self):
        windows = c.count_windows(self.flows([(0, "a", 0, 4), (10, "b", 0, 2)]))
        stats, limit = c.baseline(windows, 4)  # a: 4, 0, 0, 0
        a = {r["address"]: r for r in stats.collect()}["a"]
        self.assertAlmostEqual(a["mean"], 1.0)
        self.assertAlmostEqual(a["std"], 3 ** 0.5)
        self.assertAlmostEqual(limit, 2 + 0.999 * 2)  # over the non-empty windows 2 and 4

    def test_both_conditions_and_unseen_address(self):
        cols = "address string, flows long"
        stats = self.spark.createDataFrame([("busy", 100.0, 10.0), ("quiet", 1.0, 1.0)],
                                           "address string, mean double, std double")
        rows = [("busy", 130), ("busy", 131), ("quiet", 50), ("quiet", 51), ("new", 50), ("new", 51)]
        got = {(r["address"], r["flows"]): r["flagged"]
               for r in c.flag(self.spark.createDataFrame(rows, cols), stats, 50.0).collect()}
        self.assertEqual(got, {("busy", 130): False, ("busy", 131): True, ("quiet", 50): False,
                               ("quiet", 51): True, ("new", 50): False, ("new", 51): True})

    def test_score_day(self):
        calm = [(s, "victim", 0, 2) for s in range(0, 700, 10)] + [(s, "dns", 0, 5) for s in range(0, 700, 10)]
        later = [(703, "victim", 1, 3),    # too few to flag
                 (712, "victim", 1, 40), (712, "victim", 0, 2),
                 (725, "dns", 0, 30),      # a false alarm
                 (1500, "victim", 1, 4),   # second episode, missed
                 (1510, "dns", 0, 5)]
        flows = self.flows(calm + later)
        r = c.facts(flows)
        self.assertEqual((r["first"], r["first_attack"]), (T0, T0 + 703))
        out = c.score_day(c.count_windows(flows), r["first"], r["first_attack"])
        self.assertEqual(out["baseline"]["calm_windows"], 70)
        self.assertEqual(out["baseline"]["percentile_limit"], 5)
        day = out["whole_day"]
        self.assertEqual((day["attack_windows"], day["attack_windows_caught"]), (3, 1))
        self.assertEqual((day["attack_flows"], day["attack_flows_in_flagged_windows"]), (47, 40))
        self.assertEqual(day["seconds_to_first_alert"], 17)  # window 710 to 720, first attack flow at 703
        self.assertEqual([e["attack_windows_caught"] for e in out["episodes"]], [1, 0])
        self.assertIsNone(out["episodes"][1]["seconds_to_first_alert"])
        alarms = out["false_alarms"]
        self.assertEqual((alarms["count"], alarms["worst_addresses"][0]["address"]), (1, "dns"))
        self.assertAlmostEqual(alarms["scored_hours"], round(820 / 3600, 3))

    def test_short_calm_period_is_not_scored(self):
        with tempfile.TemporaryDirectory() as folder:
            os.makedirs(os.path.join(folder, "01-12"))
            with open(os.path.join(folder, "01-12", "x.csv"), "w") as f:
                f.write(" Destination IP, Protocol, Timestamp, Label\n"
                        "a,6,2018-12-01 09:00:00.5,BENIGN\nb,6,2018-12-01 09:09:59.5,DrDoS_NTP\n")
            out = c.run_day(self.spark, folder, "01-12")
        self.assertEqual((out["scored"], out["calm_seconds"], out["flows"]), (False, 599.0, 2))
        self.assertNotIn("whole_day", out)

    def test_whole_day_from_csv_with_a_target_never_seen_before(self):
        def lines(clock, address, label, n):
            return [f"{address},6,20/02/2018 {clock},{label}\n"] * n
        rows = [x for m in range(28, 60) for x in lines(f"08:{m}:05", "dns", "Benign", 3)]
        rows += lines("08:59:31", "victim", "DDoS attacks-LOIC-HTTP", 9) + lines("01:00:00", "dns", "Benign", 2)
        with tempfile.TemporaryDirectory() as folder:
            os.makedirs(os.path.join(folder, "20-02"))
            with open(os.path.join(folder, "20-02", "x.csv"), "w") as f:
                f.writelines(["Dst IP,Protocol,Timestamp,Label\n", *rows])
            out = json.loads(json.dumps(c.run_day(self.spark, folder, "20-02")))
        self.assertEqual((out["scored"], out["calm_seconds"]), (True, 1886.0))
        self.assertEqual(out["baseline"]["calm_windows"], 189)  # 08:28:00 to 08:59:30, whole windows only
        self.assertEqual(out["whole_day"]["seconds_to_first_alert"], 9)
        self.assertEqual(out["targets"][0]["calm_mean"], None)
        self.assertEqual(out["false_alarms"]["count"], 0)
        self.assertEqual(out["attack_flows_by_hour_protocol_and_target"],
                         [{"hour": "08:00", "protocol": "6", "address": "victim", "flows": 9}])

    def test_each_rule_alone(self):
        calm = [(s, a, 0, n) for s in range(0, 700, 10) for a, n in (("victim", 2), ("dns", 50))]
        later = [(700, "victim", 1, 60), (710, "victim", 1, 9), (710, "dns", 0, 51), (720, "new", 0, 1),
                 (1500, "victim", 1, 3), (1500, "dns", 0, 50)]
        flows = self.flows(calm + later)
        r = c.facts(flows)
        rules = compare_rules.compare(c.count_windows(flows), r["first"], r["first_attack"])["rules"]
        got = {k: (v["http_flood"]["caught"], v["udp_flood"]["caught"], v["false_alarms"]) for k, v in rules.items()}
        # Calm network windows hold 52 flows; later ones 60, 60, 1 and 53. The new address has 1 flow.
        self.assertEqual(got, {"network_z": (2, 1, 0), "address_z": (2, 1, 2), "percentile": (1, 0, 1),
                               "both": (1, 0, 1)})
        self.assertEqual(rules["address_z"]["false_alarms_on_addresses_never_seen_in_calm_period"], 1)

    def test_same_counts_on_a_stream(self):
        flows = self.flows([(0, "a", 0, 3), (9, "a", 1, 2), (10, "a", 0, 1), (4, "b", 0, 6)])
        with tempfile.TemporaryDirectory() as folder:
            flows.repartition(3).write.mode("overwrite").parquet(folder)
            stream = self.spark.readStream.schema(flows.schema).option("maxFilesPerTrigger", 1).parquet(folder)
            query = (c.count_windows(stream.withWatermark("time", "1 minute")).writeStream.format("memory")
                     .queryName("crowd").outputMode("complete").trigger(availableNow=True).start())
            self.assertTrue(query.awaitTermination(120))
            streamed = {tuple(r) for r in self.spark.table("crowd").collect()}
        self.assertEqual(streamed, {tuple(r) for r in c.count_windows(flows).collect()})
        self.assertEqual(len(streamed), 3)


if __name__ == "__main__":
    unittest.main()
