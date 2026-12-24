"""Run: docker compose run --rm spark python -m unittest discover -s tests -v"""
import os
import sys
import unittest

from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import check_labels as c  # noqa: E402


class CheckLabels(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_twin_needs_both_byte_counts_swapped(self):
        cols = ["id", c.FWD, c.BWD]
        attack = self.spark.createDataFrame([(0, 316.0, 935.0), (1, 0.0, 0.0), (2, 316.0, 935.0),
                                              (3, 50.0, 0.0)], cols)
        benign = self.spark.createDataFrame(
            [(1, 935.0, 316.0), (2, 316.0, 935.0), (3, 935.0, 7.0), (4, 0.0, 0.0), (5, 0.0, 50.0)], cols)
        got = {r["id"]: r["twin"] for r in c.with_swapped_twin(benign, attack).collect()}
        self.assertEqual(got, {1: 1, 2: 0, 3: 0, 4: 0, 5: 1})  # empty flows match nothing, no row is doubled

    def test_linked_in_either_direction(self):
        flows = self.spark.createDataFrame(
            [("bad", "web"), ("web", "bad"), ("web", "ok"), ("ok", "bad")], ["source_ip", "destination_ip"])
        self.assertEqual(c.linked(flows, ["bad"], ["web"]).count(), 2)


if __name__ == "__main__":
    unittest.main()
