"""Run: docker compose run --rm spark python -m unittest discover -s tests -v"""
import os
import sys
import unittest

from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import explain_false_alarms as fa  # noqa: E402


class FalseAlarms(unittest.TestCase):
    def test_shapes_are_counted_per_class_and_new_ones_get_zero(self):
        spark = (SparkSession.builder.master("local[2]")
                 .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        self.addCleanup(spark.stop)
        a, b, c = [(6.0, 0.0, n, 0.0, 1.0, 250.0) for n in (1.0, 2.0, 3.0)]
        train = spark.createDataFrame([(*a, 0), (*a, 1), (*a, 1), (*b, 1)], fa.SHAPE + ["is_attack"])
        test = spark.createDataFrame([a, b, c], fa.SHAPE)
        found = {r["total_fwd_packets"]: (r["train_benign"], r["train_attack"])
                 for r in fa.add_known(test, fa.known_shapes(train)).collect()}
        self.assertEqual(found, {1.0: (1, 2), 2.0: (0, 1), 3.0: (0, 0)})


if __name__ == "__main__":
    unittest.main()
