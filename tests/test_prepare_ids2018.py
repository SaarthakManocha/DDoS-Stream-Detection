"""Run: docker compose run --rm spark python -m unittest discover -s tests -v"""
import os
import sys
import unittest

from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import prepare_ids2018 as p  # noqa: E402


class PrepareIds2018(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_names(self):
        header = [n for n in [*p.NAMES, *sorted(p.SAME)] if p.NAMES.get(n, n) not in p.OPTIONAL]
        self.assertIn("total_fwd_packets", p.our_names(header))
        for wrong in (header + ["Surprise"], header[1:], header + [header[0]]):
            with self.assertRaises(SystemExit):
                p.our_names(wrong)
        self.assertEqual(len(set(p.NAMES.values())), len(p.NAMES))

    def test_unreadable_values_stop_the_run(self):
        good = ("1.5E+07", "20/02/2018 08:34:07")
        cols = ["flow_duration", "timestamp"]
        p.check_values(self.spark.createDataFrame([good, ("Infinity", good[1])], cols), "20-02")
        for bad in (("abc", good[1]), (good[0], "2018-02-20 08:34:07"), (good[0], "21/02/2018 08:34:07")):
            with self.assertRaises(SystemExit):
                p.check_values(self.spark.createDataFrame([good, bad], cols), "20-02")

    def test_a_few_wrong_dates_are_dropped_on_one_day_only(self):
        rows = [("22/02/2018 08:00:00",)] * 5 + [("11/01/1970 01:00:00",), (None,)]
        df = self.spark.createDataFrame(rows, ["timestamp"])
        self.assertEqual(p.drop_wrong_dates(df, "22-02").count(), 5)
        self.assertEqual(p.drop_wrong_dates(df, "21-02").count(), 7)  # left for the strict check
        many = self.spark.createDataFrame(rows[-1:] * 101, "timestamp string")
        with self.assertRaises(SystemExit):
            p.drop_wrong_dates(many, "22-02")

    def test_labels_and_exact_caps(self):
        rows = [("Benign", str(i)) for i in range(2000)] + [("DDOS attack-HOIC", "1")] * 30
        df = p.prepare(self.spark.createDataFrame(rows, ["label", "flow_duration"]))
        self.assertEqual(p.attack_counts(df), {"benign": 2000, "hoic": 30})
        small = p.sample(df, {"benign": 2000, "hoic": 30}, {"benign": 1000, "hoic": 100}, 42)
        kept = p.attack_counts(small)
        self.assertEqual(kept["hoic"], 30)
        self.assertTrue(900 < kept["benign"] <= 1000, kept)
        unknown = p.prepare(self.spark.createDataFrame([("Bot", "1")], ["label", "flow_duration"]))
        self.assertIsNone(unknown.first()["attack"])


if __name__ == "__main__":
    unittest.main()
