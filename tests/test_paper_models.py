"""Run: docker compose run --rm spark python -m unittest discover -s tests -v"""
import os
import random
import sys
import tempfile
import unittest

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import paper_figures  # noqa: E402
import paper_models as pm  # noqa: E402


def rows(n, seed):
    """Made-up flows with every Table 3 column. Attacks are larger, so any working model can split them."""
    rng = random.Random(seed)
    out = []
    for i in range(n):
        attack = int(i % 4 > 0)
        values = [rng.gauss(50 if attack else 5, 1) for _ in pm.FEATURES]
        if i % 10 == 0:
            values[1] = None  # flow_bytes_s is the column with gaps in the real data
        out.append((*values, "dns" if attack else "benign", attack))
    return out


class PaperModelsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        schema = ", ".join(f"{c} double" for c in pm.FEATURES) + ", attack string, is_attack int"
        cls.train, cls.test = [cls.spark.createDataFrame(rows(n, seed), schema) for n, seed in ((200, 1), (80, 2))]

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_the_20_features_of_table_3(self):
        self.assertEqual((len(pm.FEATURES), len(set(pm.FEATURES))), (20, 20))
        self.assertIn("destination_port", pm.FEATURES)

    def test_scaling_uses_training_rows_only(self):
        fitted = pm.preparation(pm.FEATURES).fit(self.train)
        vectors = [r["features"].toArray() for r in fitted.transform(self.train).collect()]
        for values in zip(*vectors):
            mean = sum(values) / len(values)
            self.assertAlmostEqual(mean, 0, places=6)
            self.assertAlmostEqual(sum((v - mean) ** 2 for v in values) / (len(values) - 1), 1, places=6)
        shifted = self.test.withColumn("flow_duration", self.test["flow_duration"] + 1000)
        self.assertGreater(min(r["features"][0] for r in fitted.transform(shifted).collect()), 10)

    def test_clusters_are_named_by_weighted_share(self):
        weights = {0: 10.0, 1: 0.5}
        named = pm.name_clusters({0: {0: 90, 1: 900}, 1: {0: 10, 1: 1100}}, weights)
        self.assertEqual([named[c]["name"] for c in (0, 1)], ["benign", "attack"])
        same = pm.name_clusters({0: {0: 100, 1: 1900}, 1: {1: 100}}, {0: 1.0, 1: 1.0})
        self.assertEqual([same[c]["name"] for c in (0, 1)], ["attack", "attack"])

    def test_six_models_run_and_the_saved_ones_are_complete(self):
        with tempfile.TemporaryDirectory() as folder:
            report = pm.run(self.train, self.test, pm.FEATURES, 42, folder)
            self.assertEqual(list(report["results"]), ["always_attack", *pm.MODELS])
            for name in pm.MODELS:
                r = report["results"][name]
                self.assertEqual((r["tp"], r["fp"], r["tn"], r["fn"]), (60, 0, 20, 0), name)
                saved = PipelineModel.load(os.path.join(folder, name)).transform(self.test.drop("attack", "is_attack"))
                self.assertEqual(sum(row["prediction"] for row in saved.collect()), 60, name)

    def test_a_missing_feature_stops_the_run(self):
        with self.assertRaises(SystemExit):
            pm.run(self.train.drop("ack_flag_count"), self.test, pm.FEATURES, 42, "unused")

    def test_metrics_from_known_counts(self):
        r = pm.all_metrics(tp=80, fp=5, tn=15, fn=20)
        self.assertEqual([r[k] for k in ("accuracy", "balanced_accuracy", "precision", "recall", "specificity", "f1",
                                         "false_positive_rate", "false_negative_rate")],
                         [0.7917, 0.775, 0.9412, 0.8, 0.75, 0.8649, 0.25, 0.2])
        self.assertEqual(pm.all_metrics(90, 10, 0, 0)["balanced_accuracy"], 0.5)

    def test_paper_table_is_copied_as_printed(self):
        self.assertEqual(list(paper_figures.PAPER), pm.MODELS)
        for tp, fn, fp, tn, *_ in paper_figures.PAPER.values():
            self.assertIn(tp + fn + fp + tn, (270,))


if __name__ == "__main__":
    unittest.main()
