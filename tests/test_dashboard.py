"""Run: docker compose run --rm spark python -m unittest discover -s tests -v"""
import json
import os
import sys
import unittest
import urllib.request

from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import check_addresses  # noqa: E402
import dashboard  # noqa: E402


class Dashboard(unittest.TestCase):
    def setUp(self):
        self.totals = dashboard.Totals()
        # (source, truth, prediction): two hits, a false alarm, a miss, a correct benign flow
        self.first = self.totals.add([("a", 1, 1.0), ("a", 1, 1.0), ("b", 0, 1.0), ("c", 1, 0.0),
                                      ("d", 0, 0.0)], [0.1, 0.2, 0.3, 0.4, 0.5], now=100.0)
        self.totals.add([("a", 1, 1.0)], [2.0], now=101.0)

    def test_totals_and_block_list(self):
        self.assertEqual(self.first, (3, 1, 1))
        s = self.totals.snapshot(101.0)
        self.assertEqual((s["scored"], s["attacks"], s["flagged"], s["missed"], s["false_alarms"]),
                         (6, 4, 4, 1, 1))
        self.assertEqual(s["blocked"], [{"ip": "a", "flagged": 3, "false_alarms": 0},
                                        {"ip": "b", "flagged": 1, "false_alarms": 1}])
        self.assertAlmostEqual(s["latency_median"], 0.35)
        self.assertEqual(s["latency_max"], 2.0)

    def test_rate_falls_to_zero_when_flows_stop(self):
        self.assertAlmostEqual(self.totals.snapshot(101.0)["rate"], 6 / dashboard.WINDOW)
        self.assertEqual(self.totals.snapshot(110.0)["rate"], 0)

    def test_page_and_state_are_served_and_need_no_other_host(self):
        server = dashboard.serve(self.totals, 0)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        url = f"http://127.0.0.1:{server.server_address[1]}"
        self.assertEqual(json.load(urllib.request.urlopen(url + "/state"))["scored"], 6)
        page = urllib.request.urlopen(url + "/").read().decode()
        self.assertNotIn("https://", page)
        self.assertNotIn("src=", page)


class Addresses(unittest.TestCase):
    def test_both_ends_are_counted(self):
        spark = (SparkSession.builder.master("local[2]")
                 .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        self.addCleanup(spark.stop)
        df = spark.createDataFrame([("d", 1, "x", "v"), ("d", 1, "v", "x"), ("d", 0, "v", "w")],
                                   ["day", "is_attack", "source_ip", "destination_ip"])
        found = {r["is_attack"]: (r["flows"], r["as_source"], r["as_destination"], r["at_neither_end"])
                 for r in check_addresses.count_ends(df, "x")}
        self.assertEqual(found, {0: (1, 0, 0, 1), 1: (2, 1, 1, 0)})


if __name__ == "__main__":
    unittest.main()
