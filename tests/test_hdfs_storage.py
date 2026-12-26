"""Run: docker compose run --rm spark python -m unittest tests.test_hdfs_storage -v   (HDFS is not needed)"""
import os
import sys
import tempfile
import unittest

import numpy as np
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import hdfs_storage as hs  # noqa: E402


def runs(local_1, hdfs_1, hdfs_2, local_2):
    counts = dict(zip(hs.ORDER, (local_1, hdfs_1, hdfs_2, local_2)))
    return {r: {"svm": {"fp": fp, "fn": fn}} for r, (fp, fn) in counts.items()}


class HdfsStorageTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "2").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_hdfs_must_lie_between_the_two_local_runs(self):
        same = {r: {"svm": np.array([0.0, 1.0])} for r in hs.ORDER}
        self.assertTrue(hs.compare(runs((5, 7), (5, 7), (6, 8), (6, 9)), same)["svm"]["hdfs_inside_local_range"])
        self.assertFalse(hs.compare(runs((5, 7), (5, 7), (7, 8), (6, 9)), same)["svm"]["hdfs_inside_local_range"])
        self.assertFalse(hs.compare(runs((5, 7), (5, 6), (5, 7), (5, 7)), same)["svm"]["hdfs_inside_local_range"])

    def test_opposite_changes_are_seen_flow_by_flow(self):
        flows = {r: {"svm": np.array([0.0, 1.0, 1.0])} for r in hs.ORDER}
        flows["hdfs_2"] = {"svm": np.array([1.0, 0.0, 1.0])}  # one more and one less: the totals would be equal
        found = hs.compare(runs(*[(1, 1)] * 4), flows)["svm"]
        self.assertTrue(found["hdfs_inside_local_range"])
        self.assertEqual(found["flows_different_from_local_1"], {"hdfs_1": 0, "hdfs_2": 2, "local_2": 0})

    def test_copy_and_checksums(self):
        with tempfile.TemporaryDirectory() as work:
            self.spark.range(100).repartition(3).write.parquet(f"{work}/a")
            hs.upload(self.spark, f"{work}/a", f"file://{work}/up/b")
            hs.upload(self.spark, f"{work}/a", f"file://{work}/up/b")  # a second copy replaces, it does not nest
            hs.download(self.spark, f"file://{work}/up/b", f"{work}/c")
            first = hs.checksums(f"{work}/a")
            self.assertEqual(len(first), 4)  # 3 Parquet files and _SUCCESS
            self.assertEqual(first, hs.checksums(f"{work}/c"))
            with open(f"{work}/c/_SUCCESS", "w") as f:
                f.write("x")
            self.assertNotEqual(first, hs.checksums(f"{work}/c"))

    def test_row_order_sees_a_swap(self):
        with tempfile.TemporaryDirectory() as work:
            up = self.spark.range(50)
            for name, rows in (("a", up), ("b", up), ("c", up.orderBy(F.desc("id")))):
                rows.coalesce(1).write.parquet(f"{work}/{name}")
            a, b, c = [hs.row_order(self.spark.read.parquet(f"{work}/{n}")) for n in "abc"]
            self.assertEqual(a[0]["sha256"], b[0]["sha256"])
            self.assertNotEqual(a[0]["sha256"], c[0]["sha256"])
            self.assertEqual([a[0]["rows"], c[0]["rows"]], [50, 50])


if __name__ == "__main__":
    unittest.main()
