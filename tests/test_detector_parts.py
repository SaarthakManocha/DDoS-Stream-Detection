"""T30 on made-up rows. Run: docker compose run --rm spark python -m unittest discover -s tests"""
import os
import sys
import tempfile
import unittest

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import check_replies as c  # noqa: E402
import detector_parts as p  # noqa: E402
import two_stage as t  # noqa: E402

VICTIM = t.SETUP["20-02"]["victim"]
SETTING = {"signals": ["F", "P"], "margin": 0.75, "in_a_row": 1}


def made_up():
    """15 calm windows of a busy and a quiet address, then a flood of packets and a flood of flows on the quiet victim."""
    sources = [(s, a, "user", n, 2 * n) for s in range(0, 150, 10) for a, n in (("busy", 100), (VICTIM, 2))]
    sources += [(150, "busy", "user", 100, 200), (150, VICTIM, "user", 2, 4), (150, VICTIM, "bot", 3, 9000),
                (160, VICTIM, "user", 2, 4), (160, VICTIM, "bot", 4000, 4000)]
    sources = pd.DataFrame(sources, columns=["start", "address", "source", "flows", "packets"])
    targets = sources.groupby(["start", "address"]).agg(flows=("flows", "sum"), packets=("packets", "sum"), sources=("source", "size")).reset_index()
    attacks = pd.DataFrame([(150, VICTIM, "udp_flood", 3, 9000, 151.0), (160, VICTIM, "http_flood", 4000, 4000, 161.0)],
                           columns=["start", "address", "attack", "flows", "packets", "first"])
    return targets, attacks, {"calm": [0, 150], "test": [[150, 170]]}, sources


class Parts(unittest.TestCase):
    def test_nothing_taken_out_is_the_tagged_detector(self):
        targets, _, periods, _ = made_up()
        ours, tagged = p.learn(targets, periods["calm"], 10), t.Learned(targets, periods["calm"], 10)
        self.assertEqual(ours.highest, tagged.highest)
        for x in t.SIGNALS:
            np.testing.assert_array_equal(ours.levels.relative(targets, x), tagged.levels.relative(targets, x))

    def test_without_b_and_without_c(self):
        targets, _, periods, _ = made_up()
        no_b, no_c = p.learn(targets, periods["calm"], 10, own=False), p.learn(targets, periods["calm"], 10, network=False)
        row = targets[(targets["start"] == 150) & (targets["address"] == "busy")]
        self.assertAlmostEqual(no_b.levels.relative(row, "F")[0], 1)   # (100 + 100) / (0 + 100): a busy server looks like an attack
        self.assertAlmostEqual(no_b.highest["F"], 1)                    # learned again, so the limit moves with it
        self.assertAlmostEqual(no_c.levels.relative(row, "F")[0], 0)   # (100 + 1) / (100 + 1)
        self.assertEqual(no_c.levels.network, {"F": 1.0, "P": 1.0, "S": 1.0})

    def test_each_signal_sees_its_own_flood(self):
        data, caught = made_up(), {}
        for variant in ("full", "flows_only", "packets_only"):
            r, _ = p.run("20-02", SETTING, data, **p.VARIANTS[variant])
            caught[variant] = [r["attacks"][a]["caught"] for a in ("http_flood", "udp_flood")]
            self.assertEqual(r["false_alarms"], 0)
        self.assertEqual(caught, {"full": [1, 1], "flows_only": [1, 0], "packets_only": [1, 1]})

    def test_stage_2_spares_the_normal_user(self):
        data = made_up()
        flows = pd.DataFrame([(150, VICTIM, "bot", "udp_flood"), (150, VICTIM, "user", "benign"), (150, "busy", "user", "benign")],
                             columns=["start", "address", "source", "attack"])
        for variant, false in (("full", 0), ("without_stage_2", 1), ("without_b", 1)):  # without b nothing may stay, so everybody is marked
            r, _ = p.run("20-02", SETTING, data, flows, **p.VARIANTS[variant])
            self.assertEqual((r["flows"]["tp"], r["flows"]["fp"]), (1, false), variant)

    def test_count_needed_at_the_victim_gives_the_alert(self):
        targets, attacks, periods, sources = made_up()
        r, _ = p.run("20-02", SETTING, (targets, attacks, periods, sources))
        need, learned = r["needed_at_the_victim"]["F"], p.learn(targets, periods["calm"], 10)
        level = learned.levels.relative(pd.DataFrame({"address": [VICTIM], "flows": [need]}), "F")[0]
        self.assertAlmostEqual(level, learned.limits(0.75)["F"])

    def test_a_changed_number_is_noticed(self):
        r, _ = p.run("20-02", SETTING, made_up())
        self.assertEqual(p.differs(r, r), [])
        self.assertEqual(p.differs(r, {**r, "false_alarms": 9}), ["false_alarms"])


class Replies(unittest.TestCase):
    def test_answers_are_matched_by_port_and_minute(self):
        rows = [("172.16.0.1", 5000, c.SERVER, 80, "7/7/2017 3:56", "DDoS"), (c.SERVER, 80, "172.16.0.1", 5000, "7/7/2017 3:57", "BENIGN"),
                (c.SERVER, 80, "172.16.0.1", 5000, "7/7/2017 3:59", "BENIGN"), (c.SERVER, 80, "172.16.0.1", 6000, "7/7/2017 3:56", "DDoS"),
                (c.SERVER, 443, "172.16.0.1", 5000, "7/7/2017 3:56", "BENIGN")]
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "f.csv")
            pd.DataFrame(rows, columns=["Source IP", " Source Port", " Destination IP", " Destination Port", " Timestamp", " Label"]).to_csv(path, index=False)
            flows = c.read(path)
        self.assertEqual(flows["start"][0], pd.Timestamp("2017-07-07 15:56").timestamp())
        r = c.replies(flows)
        self.assertEqual((r["flows"], r["labelled_benign"], r["to_a_port_of_a_ddos_flow"], r["to_a_port_of_a_ddos_flow_of_the_same_or_the_minute_before"]), (3, 2, 2, 1))
        self.assertEqual(c.replies(flows, {flows["start"][1]})["flows"], 1)


if __name__ == "__main__":
    unittest.main()
