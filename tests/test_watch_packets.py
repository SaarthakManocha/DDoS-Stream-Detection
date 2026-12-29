"""T18 on made-up rows. Run: docker compose run --rm spark python -m unittest discover -s tests"""
import copy
import json
import os
import sys
import tempfile
import unittest

from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import watch_crowd as w  # noqa: E402
import watch_packets as p  # noqa: E402

T0 = 1519115280  # 20-02-2018 08:28:00


class WatchPackets(unittest.TestCase):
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
        """rows: (start in seconds after T0, duration, address, packets, is_attack, how many)"""
        data = [(float(T0 + s), float(T0 + s + d), a, float(n), float(d), y) for s, d, a, n, y, many in rows for _ in range(many)]
        df = self.spark.createDataFrame(data, "started double, ended double, address string, packets double, seconds double, is_attack int")
        return df.withColumn("started", df.started.cast("timestamp")).withColumn("ended", df.ended.cast("timestamp"))

    def day(self):
        calm = [(s, 1, a, n, 0, many) for s in range(0, 700, 10) for a, n, many in (("victim", 3, 2), ("dns", 2, 5))]
        later = [(703, 25, "victim", 3, 1, 40),    # first flood: many small flows, all end at 728
                 (725, 1, "dns", 2, 0, 30),        # false alarm of both (60 packets)
                 (745, 1, "dns", 2, 0, 6),         # 12 packets, 6 flows: above both limits
                 (755, 1, "new", 500, 0, 1),       # never seen, one flow: packets only
                 (1502, 60, "victim", 9000, 1, 2)] # second flood: two flows, many packets, end at 1562
        return self.flows(calm + later)

    def score(self, way):
        flows = self.day()
        r = p.facts(flows)
        return p.score_way(p.count_windows(flows, way), r["first"], r["first_attack"])

    def test_flows_alone_by_start_is_t15(self):
        flows = self.day()
        r = p.facts(flows)
        old = w.score_day(w.count_windows(flows.withColumnRenamed("started", "time")), r["first"], r["first_attack"])
        new = p.score_way(p.count_windows(flows, "A"), r["first"], r["first_attack"])
        self.assertEqual(p.check_t15(new, old)["caught"], [1, 0])
        wrong = copy.deepcopy(old)
        wrong["false_alarms"]["count"] += 1
        with self.assertRaises(SystemExit):
            p.check_t15(new, wrong)

    def test_packets_catch_what_flows_miss_and_the_wait_starts_at_the_first_start(self):
        for way, waits in (("A", (7, 8)), ("B", (27, 68))):  # A: windows 700 and 1500; B: 720 and 1560
            r = self.score(way)
            http, udp = (r["floods"][f] for f in p.FLOODS)
            self.assertEqual((http["flows"]["caught"], udp["flows"]["caught"], udp["packets"]["caught"], udp["either_one"]["caught"]), (1, 0, 1, 1), way)
            self.assertEqual((http["either_one"]["seconds_from_first_attack_flow_to_first_alert"],
                              udp["packets"]["seconds_from_first_attack_flow_to_first_alert"]), waits)
            self.assertIsNone(udp["flows"]["first_alert"])
            self.assertEqual((http["attack_packets"], udp["attack_packets"], udp["attack_flows"]), (120, 18000, 2))
            self.assertEqual(r["limits"], {"flows": 5.0, "packets": 10.0})
            self.assertEqual(r["calm_windows"], 70)

    def test_either_one_counts_an_overlap_once(self):
        alarms = self.score("A")["false_alarms"]
        self.assertEqual([alarms[r]["count"] for r in p.RULES], [2, 3, 3])
        self.assertEqual(alarms["either_one"]["made_of"], {"flows_only": 0, "packets_only": 1, "both": 2})
        self.assertEqual((alarms["either_one"]["addresses"], alarms["packets"]["on_addresses_never_seen_in_calm_period"]), (2, 1))
        self.assertEqual({a["address"]: a["false_alarms"] for a in alarms["either_one"]["worst_addresses"]}, {"dns": 2, "new": 1})

    def test_false_alarms_on_own_addresses(self):
        flows = self.day()
        r = p.facts(flows)
        got = p.on_own_addresses(p.count_windows(flows, "A"), r["first"], r["first_attack"], own="dn")
        self.assertEqual(got, {"false_alarms": 3, "on_own_addresses": 2, "own_addresses_flagged": 1})

    def test_a_flow_that_ends_after_the_calm_period_does_not_set_its_level(self):
        calm = [(s, 1, "a", 2, 0, 1) for s in range(0, 700, 10)]
        flows = self.flows(calm + [(695, 20, "a", 999, 0, 1), (705, 1, "v", 1, 1, 1), (1500, 1, "v", 1, 1, 1)])
        r = p.facts(flows)
        limits = {way: p.flag_all(p.count_windows(flows, way), T0, T0 + 700)[1]["packets"] for way in p.WAYS}
        self.assertEqual(r["first_attack"], T0 + 705)
        self.assertGreater(limits["A"], 900)
        self.assertEqual(limits["B"], 2)

    def csv(self, folder, rows):
        os.makedirs(os.path.join(folder, "20-02"))
        with open(os.path.join(folder, "20-02", "x.csv"), "w") as f:
            f.write("Dst IP,Protocol,Timestamp,Flow Duration,Tot Fwd Pkts,Label\n" + "".join(",".join(r) + "\n" for r in rows))

    def test_reads_the_raw_file(self):
        with tempfile.TemporaryDirectory() as folder:
            self.csv(folder, [("a", "6", "20/02/2018 08:27:59", "2000000", "7", "Benign"), ("b", "17", "20/02/2018 01:14:18", "1500000", "9", "DDoS attacks-LOIC-HTTP")])
            got = {r[0]: r[1:] for r in p.read_flows(self.spark, folder).selectExpr(
                "address", "string(started)", "string(ended)", "packets", "is_attack").collect()}
        self.assertEqual(got, {"a": ("2018-02-20 20:27:59", "2018-02-20 20:28:01", 7.0, 0), "b": ("2018-02-20 13:14:18", "2018-02-20 13:14:19.5", 9.0, 1)})

    def test_stops_on_unreadable_packets(self):
        for duration, packets in (("5", "x"), ("-1", "3"), ("", "3")):
            with tempfile.TemporaryDirectory() as folder:
                self.csv(folder, [("a", "6", "20/02/2018 09:00:00", duration, packets, "DDoS attacks-LOIC-HTTP")])
                with self.assertRaises(SystemExit):
                    p.facts(p.read_flows(self.spark, folder))

    def test_condition(self):
        way = lambda caught, alarms: {"floods": {"udp_flood": {"either_one": {"windows": 56, "caught": caught}}}, "false_alarms": {"either_one": {"count": alarms}}}
        self.assertEqual([p.condition(way(*x), 37)["met"] for x in ((28, 74), (27, 74), (28, 75))], [True, False, False])

    def test_comparison_leaves_cells_empty(self):
        table = json.loads(json.dumps(p.comparison({way: self.score(way) for way in p.WAYS})))["rows"]
        self.assertEqual(table["counting_packets_B"]["20-02"]["udp_flood"], [1, 1])
        self.assertIsNone(table["counting_packets_B"]["03-11"])
        self.assertIsNone(table["winner"]["20-02"]["udp_flood"])
        self.assertGreater(table["logistic_regression"]["03-11"]["portmap"], 0.9)


if __name__ == "__main__":
    unittest.main()
