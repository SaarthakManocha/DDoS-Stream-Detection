"""Run: docker compose run --rm spark python -m unittest discover -s tests -v"""
import os
import sys
import unittest

from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import adapt_network as a  # noqa: E402
from train import add_weights  # noqa: E402


class AdaptNetwork(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_every_dataset_and_class_weighs_the_same(self):
        rows = [("x", 1)] * 6 + [("x", 0)] * 2 + [("y", 1)] * 3 + [("y", 0)] * 1
        df = self.spark.createDataFrame(rows, ["dataset", "is_attack"])
        weighted, counts = a.equal_weights(df)
        sums = [r["s"] for r in weighted.groupBy("dataset", "is_attack").agg({"weight": "sum"})
                .withColumnRenamed("sum(weight)", "s").collect()]
        self.assertEqual([round(s, 9) for s in sums], [3.0] * 4)
        self.assertEqual(counts["x attack"], 6)

    def test_one_dataset_gets_the_weights_of_train_py(self):
        df = self.spark.createDataFrame([("x", 1)] * 6 + [("x", 0)] * 2, ["dataset", "is_attack"])
        new = {(r["is_attack"], r["weight"]) for r in a.equal_weights(df)[0].collect()}
        self.assertEqual(new, {(r["is_attack"], r["weight"]) for r in add_weights(df)[0].collect()})

    def test_groups(self):
        cols = ["attack", a.FWD, a.BWD, "total_fwd_packets", "total_backward_packets", "init_win_bytes_forward"]
        df = self.spark.createDataFrame([
            ("hoic", 0.0, 0.0, 2.0, 0.0, 32738.0), ("hoic", 316.0, 935.0, 3.0, 4.0, 1.0),
            ("benign", 0.0, 0.0, 2.0, 0.0, 278.0), ("benign", 0.0, 0.0, 2.0, 0.0, 256.0),
            ("benign", 0.0, 0.0, 1.0, 1.0, 278.0), ("loicudp", 0.0, 0.0, 2.0, 0.0, -1.0)], cols)
        self.assertEqual([r["attack"] for r in a.with_groups(df).collect()],
                         ["hoic_empty", "hoic_not_empty", "benign_empty_window_278_279",
                          "benign_empty_other_window", "benign_not_empty", "loicudp"])


if __name__ == "__main__":
    unittest.main()
