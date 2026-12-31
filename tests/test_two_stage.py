"""T28 on made-up rows. Run: docker compose run --rm spark python -m unittest discover -s tests"""
import json
import os
import sys
import tempfile
import unittest
from unittest import mock

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import two_stage as t  # noqa: E402


def table(rows, columns=("start", "address", "flows", "packets", "sources")):
    return pd.DataFrame(rows, columns=list(columns))


class StageOne(unittest.TestCase):
    def test_own_level_counts_empty_windows(self):
        rng = np.random.default_rng(1)
        for windows in (5, 70, 423, 635):
            codes, values, wanted = [], [], []
            for a in range(6):
                seen = rng.integers(1, windows + 1)
                x = rng.integers(1, 50, seen)
                codes += [a] * seen
                values += list(x)
                wanted.append(np.quantile(np.r_[x, np.zeros(windows - seen)], 0.99))
            order = rng.permutation(len(codes))
            np.testing.assert_allclose(t.own_level(np.array(codes)[order], np.array(values)[order], 6, windows), wanted)

    def test_relative_level_is_doublings_above_normal(self):
        calm = table([(s, "busy", 100, 100, 1) for s in range(0, 100, 10)])
        levels = t.Levels(calm, 10)
        seen = table([(100, "busy", 700, 100, 1), (100, "new", 700, 100, 1)])
        np.testing.assert_allclose(levels.relative(seen, "F"), [2, 3])  # c = 100, b = 100 or 0

    def test_limit_comes_from_the_last_third_and_levels_from_all(self):
        rows = [(s, "a", 10, 10, 1) for s in range(0, 60, 10)] + [(s, "a", 30, 10, 1) for s in range(60, 90, 10)]
        learned = t.Learned(table(rows), [0, 90], 10)
        self.assertEqual(learned.middle, 60)
        self.assertAlmostEqual(learned.highest["F"], 1)          # (30 + 10) / (10 + 10)
        self.assertAlmostEqual(learned.levels.network["F"], 30)  # learned again with the last third
        self.assertAlmostEqual(learned.limits(2)["F"], 3)
        self.assertEqual(t.Learned(table([(s, "a", 1, 1, 1) for s in range(0, 80, 10)]), [0, 80], 10).middle, 50)  # BOUN: 5 and 3 windows

    def test_two_in_a_row_needs_neighbours_of_one_address(self):
        x = table([(0, "a", 1, 1, 1), (10, "a", 1, 1, 1), (30, "a", 1, 1, 1), (40, "b", 1, 1, 1), (50, "b", 1, 1, 1)])
        above = np.array([True, True, True, True, False])
        self.assertEqual(list(t.in_a_row(x, above, 1, 10)), list(above))
        self.assertEqual(list(t.in_a_row(x, above, 2, 10)), [False, True, False, False, False])

    def test_two_in_a_row_needs_the_same_signal(self):
        x = table([(0, "a", 1, 1, 1), (10, "a", 1, 1, 1)])
        learned = mock.Mock(seconds=10, limits=lambda d: {"F": d, "P": d, "S": d})
        relative = {"F": np.array([1, -1]), "P": np.array([-1, 1]), "S": np.array([-1, -1])}
        self.assertEqual(list(t.alerts(x, relative, learned, {"signals": ["F", "P"], "margin": 0, "in_a_row": 2})), [False, False])
        self.assertEqual(list(t.alerts(x, relative, learned, {"signals": ["F", "P"], "margin": 0, "in_a_row": 1})), [True, True])

    def row(self, http, udp, false, hour=0, **more):
        return {"http_flood": {"share": http}, "udp_flood": {"share": udp}, "false_alarms": false, "false_alarms_per_hour": hour, **more}

    def test_choice_over_both_lengths(self):
        def pair(signals, d, a, b):
            return [self.row(*x, signals=list(signals), margin=d, in_a_row=1) for x in (a, b)]
        pairs = [pair("FP", 0, (1, 1, 9), (1, 1, 9)), pair("FP", .5, (1, 1, 1), (.96, 1, 4)), pair("FP", .75, (.95, 1, 4), (1, 1, 1)),
                 pair("FP", 1, (1, 1, 0), (.94, 1, 0))]
        self.assertEqual(t.best(*zip(*pairs)), ({"signals": ["F", "P"], "margin": .75, "in_a_row": 1}, True))
        pairs = [pair("F", 0, (1, 0, 0), (1, 1, 0)), pair("P", 1, (.5, 1, 7), (.6, 1, 0)), pair("P", 0, (.5, .9, 9), (1, 1, 0))]
        self.assertEqual(t.best(*zip(*pairs)), ({"signals": ["P"], "margin": 1, "in_a_row": 1}, False))

    def test_choice_of_a_rival(self):
        rows = [(1, 1, 5, 10.1), (.5, 1, 5, 10), (1, .5, 4, 1), (.5, 1, 4, 1), (.4, 1, 0, 0)]
        pairs = [[self.row(*x, setting=i), self.row(1, 1, 0, setting=i)] for i, x in enumerate(rows)]
        self.assertEqual(t.best_rival(*zip(*pairs)), (2, True))
        self.assertEqual(t.best_rival(*zip(*[[self.row(1, 1, 99, 99, setting=0), self.row(1, 1, 9, setting=0)],
                                             [self.row(0, 0, 50, 50, setting=1), self.row(0, 0, 9, setting=1)]])), (1, False))

    def test_gate(self):
        def tables(false):
            return {n: {"rows": [{**t.GATE["setting"], "http_flood": {"caught": g[0], "windows": g[1]}, "udp_flood": {"caught": g[2], "windows": g[3]},
                                  "false_alarms": g[4] + false}]} for n, g in ((n, t.GATE[n]) for n in t.LENGTHS)}
        self.assertEqual(t.gate(t.GATE["setting"], tables(0)), [])
        self.assertEqual(len(t.gate({**t.GATE["setting"], "margin": 1}, tables(1))), 3)


class StageTwo(unittest.TestCase):
    sources = table([(0, "v", "s1", 1, 60), (0, "v", "s2", 50, 30), (0, "v", "s3", 1, 10), (0, "v", "s0", 1, 30), (10, "v", "s9", 9, 999)],
                    ("start", "address", "source", "flows", "packets"))

    def mark(self, allowed, signal="packets", most=1000):
        alerted = table([(0, "v", signal, allowed)], ("start", "address", "signal", "allowed"))
        marked, result = t.causes(alerted, self.sources, most)
        return list(marked["source"]), int(result["needed"].iloc[0])

    def test_marks_until_the_rest_is_allowed(self):
        self.assertEqual(self.mark(70), (["s1"], 1))            # exactly the allowed rest stays
        self.assertEqual(self.mark(69), (["s1", "s0"], 2))      # equal sources in the order of their address
        self.assertEqual(self.mark(5, "flows"), (["s2"], 1))
        self.assertEqual(self.mark(130), ([], 0))

    def test_too_many_sources_marks_none(self):
        self.assertEqual(self.mark(1, most=3), ([], 4))
        self.assertEqual(len(self.mark(1, most=4)[0]), 4)

    def test_takes_the_signal_with_the_larger_excess(self):
        targets = table([(0, "v", 53, 130, 4)])
        learned = mock.Mock(limits=lambda d: {"F": 1.0, "P": 1.0, "S": 1.0})
        learned.levels.usual = lambda a, x: np.full(len(a), 40.0)
        learned.levels.network = {"F": 5.0, "P": 10.0}
        for f, p, wanted in ((3.0, 2.0, "flows"), (2.0, 3.0, "packets"), (-2.0, -1.0, "packets")):  # the last: only S gave the alert
            relative = {"F": np.array([f]), "P": np.array([p]), "S": np.array([9.0])}
            _, r = t.second_stage(targets, relative, np.array([True]), learned, {"signals": ["F", "P", "S"], "margin": 0}, self.sources)
            self.assertEqual(r["signal"].iloc[0], wanted)
            self.assertEqual(r["allowed"].iloc[0], 40)  # the target's own usual level, without the network's


class Rivals(unittest.TestCase):
    def test_counting_is_t15s_rule(self):
        rows = [(s, "a", 10, 1, 1) for s in range(0, 100, 10)] + [(100, "a", 11, 1, 1), (100, "new", 11, 1, 1), (110, "new", 10, 1, 1)]
        flags, limit = t.counting(table(rows), [0, 100], 10, "flows")
        self.assertEqual(limit, 10)
        self.assertEqual(list(flags[-3:]), [True, True, False])
        rows += [(s, "wild", 100 if s else 1, 1, 1) for s in range(0, 50, 10)] + [(120, "wild", 101, 1, 1)]
        self.assertFalse(t.counting(table(rows), [0, 100], 10, "flows")[0][-1])  # above the network's limit, not above its own

    def test_entropy_freezes_during_an_alarm(self):
        def window(s, victim):
            return [(s, "a", 1, 10, 1), (s, "b", 1, 10, 1), (s, "v", 1, victim, 1)]
        rows = [r for s, v in ((0, 10), (10, 10), (20, 500), (30, 500), (40, 10), (50, 11)) for r in window(s, v)]
        self.assertEqual(t.entropy_alarms(table(rows), .13, .01), {0: False, 10: False, 20: True, 30: True, 40: False, 50: False})
        self.assertEqual(t.entropy_alarms(table([(0, "a", 1, 5, 1), (0, "b", 1, 5, 1), (10, "a", 1, 5, 1)]), .13, .01), {0: False, 10: True})  # one target: 0

    def test_learned_rivals(self):
        rng = np.random.default_rng(0)
        rows = [(s, f"a{i}", *rng.integers(1, 20, 3)) for s in range(0, 600, 10) for i in range(5)] + [(600, "v", 90000, 900000, 5000)]
        targets = table(rows)
        wanted = {"isolation_forest": [(256, "max"), (4096, "2 max")], "autoencoder": [(3, "max"), (3, "99.9%"), (2, "5 max")]}
        with mock.patch.object(t, "SEEDS", [42]):
            found = t.learned_rivals(targets, t.Learned(targets, [0, 600], 10), wanted)
        self.assertEqual(set(found), {(r, s) for r, x in wanted.items() for s in x})
        # Only the autoencoder must see it: a forest cannot tell "far outside" from "at the edge" of what it was fitted on.
        self.assertTrue(found["autoencoder", (3, "max")][42][-1])
        for (name, (_, cut)), runs in found.items():
            self.assertEqual(int(runs[42][200:300].sum()), cut == "99.9%", (name, cut))  # above the highest score of the last third: nothing

    def test_cut_offs(self):
        np.testing.assert_allclose([t.cut_off(np.arange(1001.0), c) for c in ("99.9%", "max", "2 max", "5 max")], [999, 1000, 2000, 5000])


class Judging(unittest.TestCase):
    def judge(self):
        attacks = table([(600, "v", "big", 1, 1, 605.0), (610, "v", "big", 1, 1, 612.0), (900, "v", "slow", 1, 1, 900.0), (610, "x", "big", 1, 1, 611.0),
                         (1200, "v", "heartbleed", 1, 1, 1200.0)], ("start", "address", "attack", "flows", "packets", "first"))
        with mock.patch.dict(t.SETUP, {"d": {"seconds": 10, "victim": "v", "floods": ("big",)}}):
            return t.Judge("d", attacks, {"test": [[600, 1500], [5000, 5100]]})

    def test_windows(self):
        r = self.judge().by_window([590, 610, 610, 900, 1200, 5000], ["v", "v", "x", "v", "v", "v"])
        self.assertEqual((r["attacks"]["big"]["caught"], r["attacks"]["big"]["windows"], r["attacks"]["big"]["seconds_to_first_alert"]), (1, 2, 15))
        self.assertEqual(r["floods"], {"windows": 2, "caught": 1, "share": 0.5})
        self.assertEqual((r["false_alarms"], r["false_alarms_on_the_victim"]), (3, 2))  # x, the heartbleed window and 5000. 590 is calm time
        self.assertAlmostEqual(r["false_alarms_per_hour"], 3 / (1000 / 3600))
        self.assertEqual(self.judge().by_window([610, 620])["false_alarms"], 1)  # a method without targets

    def test_flows_and_ranges(self):
        j = self.judge()
        flows = table([(610, "v", "s", "big"), (610, "v", "t", "big"), (610, "v", "u", "benign"), (5000, "z", "u", "benign")],
                      ("start", "address", "source", "attack"))
        r = {**j.by_window([610], ["v"]), "flows": j.by_flow(flows, np.array([True, False, True, False]))}
        self.assertEqual([r["flows"][k] for k in ("tp", "fn", "fp", "tn", "balanced_accuracy")], [1, 1, 1, 1, 0.5])
        self.assertEqual(r["flows"]["benign_to_the_victim"], {"flows": 1, "flagged": 1})
        ranges = j.ranges(r)
        self.assertEqual(ranges["share"]["floods"], [0.5, 0.5])  # both windows lie in one block
        self.assertEqual(ranges["false_alarms_per_hour"], [0, 0])
        self.assertNotIn("_blocks", json.dumps(t.clean(r)))

    def test_boun_window_with_a_moment_of_attack_does_not_count(self):
        attacks = table([(270, "v", "a", 1, 1, 279.9), (280, "v", "a", 1, 1, 280.0), (290, "v", "a", 1, 1, 290.0)],
                        ("start", "address", "attack", "flows", "packets", "first"))
        with mock.patch.dict(t.SETUP, {"d": {"seconds": 10, "victim": "v", "floods": ("a",)}}), mock.patch.dict(t.BOUN_ATTACKS, {"d": {"a": (279.9, 291.0)}}):
            j = t.Judge("d", attacks, {"test": [[80, 480]]})
        r = j.by_window([270, 270, 280], ["v", "x", "v"])
        self.assertEqual((r["floods"]["windows"], r["floods"]["caught"], r["false_alarms"], r["alerts_not_counted"]), (2, 1, 1, 1))
        self.assertEqual(j.by_window([270])["false_alarms"], 0)

    def test_verdicts(self):
        def data(ours, count, forest):
            make = lambda caught, false: {"floods": {"windows": 10, "caught": caught}, "false_alarms": false}
            seeds = lambda caught, false: {"floods": {"windows": 10, "caught": {"median": caught}}, "false_alarms": {"median": false}}
            return {n: {"methods": {"two_stage": make(*ours), "counting_flows": make(*count), "isolation_forest": seeds(*forest), "autoencoder": seeds(0, 99)}}
                    for n in ("ids2017", "boun_tcp", "boun_udp")}
        v = t.verdicts(data((9, 5), (8, 5), (9, 7)))
        self.assertEqual(v["works_on_a_new_network"], {"ids2017": True, "boun": True})
        self.assertTrue(v["better_than_counting_flows"])
        self.assertTrue(v["better_than_the_learned_rivals"])  # equal windows, fewer false alarms
        self.assertFalse(t.verdicts(data((9, 5), (8, 5), (9, 5)))["better_than_the_learned_rivals"])  # equal in both
        self.assertFalse(t.verdicts(data((9, 6), (8, 5), (0, 0)))["better_than_counting_flows"])
        self.assertEqual(t.verdicts(data((8, 0), (8, 5), (0, 0)))["works_on_a_new_network"], {"ids2017": False, "boun": False})


class Files(unittest.TestCase):
    """The whole test run on made-up files in the layout of the real ones."""
    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.TemporaryDirectory()
        cls.ids, cls.boun = os.path.join(cls.dir.name, "ids"), os.path.join(cls.dir.name, "boun")
        os.makedirs(cls.ids)
        os.makedirs(cls.boun)
        cls.rows_ids, cls.rows_boun = cls.write_ids(), cls.write_boun()
        cls.spark = t.session()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.dir.cleanup()

    @classmethod
    def write_ids(cls):
        with open("tests/ids2017_header.txt", encoding="latin-1") as f:
            header = f.read().rstrip("\n")
        names = [c.strip() for c in header.split(",")]
        rng, counts = np.random.default_rng(3), {}

        def line(time, source, to, label, packets=2):
            x = {n: str(rng.integers(1, 90)) for n in names}
            x.update({"Flow ID": "x", "Source IP": source, "Destination IP": to, "Timestamp": time, "Total Fwd Packets": str(packets), "Label": label,
                      "Flow Bytes/s": "Infinity" if rng.random() < .1 else "5"})
            return ",".join(x[n] for n in names)
        web, attacker = "192.168.10.50", "172.16.0.1"
        clock12 = lambda minute: ((minute // 60 - 1) % 12 + 1, minute % 60)
        days = {"Monday-WorkingHours.pcap_ISCX.csv": [line("03/07/2017 {:02d}:{:02d}:{:02d}".format(*clock12(m), s), f"10.0.0.{s % 4}", to, "BENIGN")
                                                      for m in range(8 * 60 + 55, 17 * 60) for s, to in ((1, web), (30, "8.8.8.8"), (59, "8.8.8.8"))]}
        wednesday = [line("5/7/2017 {}:{:02d}".format(*clock12(m)), "10.0.0.1", "8.8.8.8", "BENIGN") for m in range(8 * 60 + 42, 14 * 60)]
        for label, minute, flows, packets in (("DoS slowloris", 590, 2, 2), ("DoS Slowhttptest", 620, 2, 2), ("DoS Hulk", 650, 300, 3),
                                              ("DoS GoldenEye", 680, 300, 3), ("Heartbleed", 795, 1, 2)):
            wednesday += [line("5/7/2017 {}:{:02d}".format(*clock12(minute + i)), attacker, web, label, packets) for i in range(3) for _ in range(flows)]
        days["Wednesday-workingHours.pcap_ISCX.csv"] = wednesday
        days["Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv"] = (
            [line(f"7/7/2017 3:{m}", "10.0.0.1", "8.8.8.8", "BENIGN") for m in range(30, 60)]
            + [line(f"7/7/2017 3:{m}", attacker, web, "DDoS") for m in (56, 57) for _ in range(300)])
        for name, lines in days.items():
            with open(os.path.join(cls.ids, name), "w", encoding="latin-1") as f:
                f.write("\n".join([header, *lines]) + "\n")
            counts[name] = len(lines)
        return counts

    @classmethod
    def write_boun(cls):
        out = {}
        for name, (file, _) in t.BOUN_FILES.items():
            rows = [(s + i / 10, "10.50.1.1", "8.8.8.8", "5", "443", "Set", "TCP") for s in range(0, 480) for i in range(2)]
            rows += [(s + .5, "78:dd:08:c4:2b:ff", "Alcatel-_70:9b:c7", "", "", "", "Generic Routing Encapsulation") for s in range(0, 480, 7)]
            for first, last in t.BOUN_ATTACKS[name].values():
                rows += [(x, f"1.{i % 250}.{i // 250}.9", "10.50.199.86", *(("77", "80", "Not set", "TCP") if name == "boun_tcp" else ("", "", "", "UDP")))
                         for i, x in enumerate(np.linspace(first, last, 4000))]
            rows.sort()
            with open(os.path.join(cls.boun, file), "w") as f:
                f.write(",".join(f'"{c}"' for c in t.BOUN_COLUMNS) + "\n")
                for i, (x, source, to, a, b, ack, protocol) in enumerate(rows, 1):
                    f.write(",".join(f'"{v}"' for v in (f"{x:.6f}", i, 64, source, to, a, b, "Set" if ack else "", ack, ack, "252,87", protocol)) + "\n")
            out[name] = (file, len(rows))
        return out

    def patched(self, folder):
        return mock.patch.multiple(t, DATA=folder, IDS2017=self.ids, BOUN=self.boun, IDS_FILES=self.rows_ids, BOUN_FILES=self.rows_boun)

    def test_the_clock(self):
        rows = [("03/07/2017 08:55:58",), ("5/7/2017 12:01",), ("5/7/2017 1:05",), ("7/7/2017 7:59",), ("7/7/2017 11:00",)]
        found = self.spark.createDataFrame(rows, ["timestamp"]).select(t.ids_time().cast("string").alias("x")).toPandas()["x"]
        self.assertEqual(list(found), ["2017-07-03 08:55:58", "2017-07-05 12:01:00", "2017-07-05 13:05:00", "2017-07-07 19:59:00", "2017-07-07 11:00:00"])

    def test_boun_flows_and_attack_times(self):
        with tempfile.TemporaryDirectory() as folder, self.patched(folder):
            t.count_boun(self.spark, "boun_tcp")
            targets, attacks, periods = t.load("boun_tcp")
        google = targets[targets["address"] == "8.8.8.8"].iloc[0]
        self.assertEqual((google["flows"], google["packets"], google["sources"]), (1, 20, 1))  # one set of addresses and ports, 20 packets
        self.assertEqual(sorted(attacks["start"]), [80, 90, 100, 180, 190, 200, 270, 280, 290, 300, 380, 390, 400])
        self.assertEqual(periods, {"calm": [0, 80], "test": [[80, 480]]})

    def test_whole_run(self):
        """Reads, counts, runs every method, judges and writes the report. The flow models are one small model trained here."""
        import final_detector as final
        import paper_models
        rng = np.random.default_rng(5)
        rows = pd.DataFrame(rng.random((60, 20)), columns=paper_models.FEATURES).assign(is_attack=[0, 1] * 30, attack=["benign", "x"] * 30)
        with tempfile.TemporaryDirectory() as folder, self.patched(folder):
            report, choice = os.path.join(folder, "test.json"), os.path.join(folder, "choice.json")
            with open(choice, "w") as f:
                json.dump({"setting": {"signals": ["F", "P"], "margin": 0.75, "in_a_row": 1},
                           "rivals": {"entropy": [0.3, 0.1], "isolation_forest": [4096, "99.9%"], "autoencoder": [2, "2 max"]}}, f)
            paper_models.run(*[self.spark.createDataFrame(rows)] * 2, paper_models.FEATURES, 42, os.path.join(folder, "unseen_day", "42"),
                             only=("logistic_regression",))
            with mock.patch.multiple(t, TEST=report, CHOICE=choice, SEEDS=[42], FLOW_MODELS=("logistic_regression",), session=lambda: self.spark), \
                    mock.patch.object(final, "PAPER_FOLDER", folder), mock.patch.object(self.spark, "stop"):
                with mock.patch.object(t, "tag_is_set", return_value=False), self.assertRaises(SystemExit):
                    t.test(None)
                with mock.patch.object(t, "tag_is_set", return_value=True):
                    t.test(None)
                    with self.assertRaises(SystemExit):
                        t.test(None)  # once
            with open(report) as f:
                r = json.load(f)
        ids = r["data"]["ids2017"]["methods"]
        self.assertEqual(ids["two_stage"]["floods"], {"windows": 8, "caught": 8, "share": 1.0})
        self.assertEqual({a: x["windows"] for a, x in ids["two_stage"]["attacks"].items()},
                         {"hulk": 3, "goldeneye": 3, "ddos": 2, "slowloris": 3, "slowhttptest": 3})
        self.assertEqual(ids["two_stage"]["flows"]["caught_by_attack"]["hulk"], {"flows": 900, "caught": 900})
        self.assertNotIn("heartbleed", ids["two_stage"]["flows"]["caught_by_attack"])
        self.assertEqual(set(ids), {"two_stage", "counting_flows", "counting_packets", "entropy", "isolation_forest", "autoencoder", "entropy_unset",
                                    "isolation_forest_unset", "autoencoder_unset", "logistic_regression"})
        self.assertEqual([r["data"][n]["methods"]["two_stage"]["floods"]["windows"] for n in t.BOUN_FILES], [12, 12])
        self.assertGreaterEqual(r["data"]["boun_udp"]["methods"]["two_stage"]["stage_2"]["right_alerts"]["many_sources"], 1)
        self.assertEqual(set(r["verdicts"]["works_on_a_new_network"]), {"ids2017", "boun"})

    def test_tag(self):
        with tempfile.TemporaryDirectory() as git:
            self.assertFalse(t.tag_is_set(git))
            with open(os.path.join(git, "packed-refs"), "w") as f:
                f.write("abc refs/tags/paper-complete\n")
            self.assertFalse(t.tag_is_set(git))
            os.makedirs(os.path.join(git, "refs", "tags"))
            open(os.path.join(git, "refs", "tags", t.TAG), "w").close()
            self.assertTrue(t.tag_is_set(git))


if __name__ == "__main__":
    unittest.main()
