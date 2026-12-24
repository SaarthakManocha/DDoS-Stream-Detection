"""Run: docker compose run --rm spark python -m unittest discover -s tests -v"""
import os
import sys
import tempfile
import unittest

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import train  # noqa: E402


class Train(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_split_is_by_time_within_each_attack(self):
        rows = [(a, f"2018-12-01 {h}:00:{i // 2:02d}.5", i) for a, h in (("dns", 10), ("syn", 15))
                for i in range(20)]  # rows come in pairs with equal timestamps
        df = self.spark.createDataFrame(rows, ["attack", "timestamp", "i"])
        early, late = [p.collect() for p in train.split_by_time(df, 0.7)]
        self.assertEqual(len(early) + len(late), 40)
        for a in ("dns", "syn"):
            before = {r["timestamp"] for r in early if r["attack"] == a}
            after = {r["timestamp"] for r in late if r["attack"] == a}
            self.assertTrue(before and after)
            self.assertLess(max(before), min(after))

    def test_unreadable_timestamp_stops_the_run(self):
        df = self.spark.createDataFrame([("dns", "not a time")], ["attack", "timestamp"])
        with self.assertRaises(SystemExit):
            train.split_by_time(df, 0.7)

    def test_share_of_test_rows_seen_in_training(self):
        cols = ["is_attack", "a", "b"]
        early = self.spark.createDataFrame([(1, 1.0, None), (1, 1.0, None), (0, 2.0, 3.0)], cols)
        late = self.spark.createDataFrame([(1, 1.0, None), (1, 9.0, None), (0, 3.0, 2.0)], cols)
        self.assertEqual(train.seen_in_training(early, late, ["a", "b"]),
                         {"attack": 0.5, "benign": 0.0})

    def test_tree_rule_names_columns(self):
        class Tree:
            toDebugString = "Tree of depth 1\n  If (feature 1 <= 5.0)\n  Else (feature 10 > 5.0)\n"
        names = [f"c{i}" for i in range(11)]
        self.assertEqual(train.tree_rule(Tree, names), ["If (c1 <= 5.0)", "Else (c10 > 5.0)"])

    def test_xgboost_pipeline_survives_saving(self):
        rows = [(float(i), i % 7 / 7, int(i >= 20), 1.0) for i in range(40)]
        df = self.spark.createDataFrame(rows, ["a", "b", "is_attack", "weight"])
        model = Pipeline(stages=[VectorAssembler(inputCols=["a", "b"], outputCol="features"),
                                 train.xgboost_classifier(42)]).fit(df)
        with tempfile.TemporaryDirectory() as path:
            model.write().overwrite().save(path)
            loaded = PipelineModel.load(path)
            before, after = [[(r["prediction"], r["probability"]) for r in m.transform(df).collect()]
                             for m in (model, loaded)]
        self.assertEqual(before, after)
        self.assertEqual([p for p, _ in before], [float(r[2]) for r in rows])

    def test_metrics_from_known_counts(self):
        r = train.score(tp=80, fp=5, tn=15, fn=20)
        self.assertEqual((r["attack_precision"], r["attack_recall"]), (0.9412, 0.8))
        self.assertEqual((r["benign_recall"], r["false_positive_rate"]), (0.75, 0.25))
        self.assertEqual(r["attack_f1"], 0.8649)


if __name__ == "__main__":
    unittest.main()
