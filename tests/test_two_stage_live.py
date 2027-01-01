"""T30, live version, on made-up rows. Run: docker compose run --rm spark python -m unittest discover -s tests"""
import json
import os
import sys
import unittest
import urllib.request

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import dashboard  # noqa: E402
import two_stage as t  # noqa: E402
import two_stage_live as live  # noqa: E402
import two_stage_replay as replay  # noqa: E402

T, VICTIM = replay.stretch("http")[0], t.SETUP["20-02"]["victim"]
SETTING = {"signals": ["F", "P"], "margin": 0.75, "in_a_row": 1}
CALM = [T - 300, T - 150]


def targets_of(pairs):
    return pairs.groupby(["start", "address"]).agg(flows=("flows", "sum"), packets=("packets", "sum"), sources=("source", "size")).reset_index()


def rows():
    """Calm windows, a quiet one, a flood of packets from one source, and a flood from 1,001 sources."""
    out = [(s, a, "user", n, 2.0 * n) for s in range(*CALM, 10) for a, n in (("busy", 100), (VICTIM, 2))]
    out += [(T, "busy", "user", 100, 200.0), (T + 10, VICTIM, "user", 2, 4.0), (T + 10, VICTIM, "bot", 3, 9000.0)]
    out += [(T + 20, VICTIM, f"bot{i}", 5, 5.0) for i in range(1100)]
    return pd.DataFrame(out, columns=live.PAIR)


class Live(unittest.TestCase):
    def setUp(self):
        self.pairs = rows()
        table = targets_of(self.pairs)
        self.learned = t.Learned(t.part(table, *CALM), CALM, 10)
        self.old = {"targets": t.part(table, T, T + 30).reset_index(drop=True), "pairs": t.part(self.pairs, T, T + 30)}
        relative = t.relatives(self.old["targets"], self.learned)
        alert = t.alerts(self.old["targets"], relative, self.learned, SETTING)
        self.old["marked"], self.old["happened"] = t.second_stage(self.old["targets"], relative, alert, self.learned, SETTING, self.old["pairs"])
        self.old["targets"]["alert"] = alert
        self.watch = live.Watch(self.learned, SETTING, 5, {"first_attack_start": T + 3.0, "first_attack_end": T + 12.0})
        self.watch.replay = {"start": T, "end": T + 30, "speed": 1, "wall_start": 1000.0, "flows": 0, "largest_send_delay": 0}
        for i in range(3):  # one window after the other, as Spark gives them out
            here = t.part(self.pairs, T + 10 * i, T + 10 * i + 10)
            self.watch.add(here, *live.decide(here, self.learned, SETTING), 1016.5 + 10 * i)

    def test_window_by_window_equals_all_at_once(self):
        r = live.compare(self.watch, self.old, T, T + 30)
        self.assertTrue(r["identical"])
        self.assertEqual((r["alerts_live"], r["marked_live"], r["alerts_by_address"]), (2, 1, {VICTIM: 2}))
        self.assertFalse(live.compare(self.watch, self.old, T, T + 40)["identical"])  # a missing window is no success

    def test_every_kind_of_difference_is_found(self):
        for table, column, value, wanted in (("targets", "flows", 7, "different_flows"), ("targets", "packets", 7.0, "different_packets")):
            old = {**self.old, table: self.old[table].copy()}
            old[table].loc[0, column] = value
            r = live.compare(self.watch, old, T, T + 30)
            self.assertEqual((r[wanted], r["identical"]), (1, False))
        r = live.compare(self.watch, {**self.old, "marked": self.old["marked"].assign(source="other")}, T, T + 30)
        self.assertEqual((r["same_marked_sources"], r["identical"]), (False, False))
        r = live.compare(self.watch, {**self.old, "targets": self.old["targets"].assign(alert=False)}, T, T + 30)
        self.assertEqual((r["same_alerts"], r["identical"]), (False, False))
        r = live.compare(self.watch, {**self.old, "pairs": self.old["pairs"].iloc[1:]}, T, T + 30)
        self.assertEqual((r["same_sources_and_their_counts"], r["identical"]), (False, False))

    def test_where_the_time_goes(self):
        r = live.timing(self.watch, VICTIM)
        self.assertEqual(r["seconds_from_first_attack_flow_to_alert"], 23.5)  # window 10 to 20 s, result at 26.5 s, attack at 3 s
        self.assertEqual(list(r["of_which"].values()), [9.0, 8.0, 5, 1.5])
        self.assertIsNone(live.timing(self.watch, "nobody"))

    def test_page_data(self):
        s = self.watch.snapshot(1040.0)
        self.assertEqual((s["alert"]["signal"], s["alert"]["windows"], s["alert"]["too_many"], s["alert"]["sources"]), ("F", 2, True, []))
        self.assertEqual([x[2] for x in s["series"]], [0, 5, 5500])
        self.assertIsNone(s["series"][0][1])
        self.assertEqual((s["focus"]["address"], s["focus"]["now"], s["focus"]["alert"]), (VICTIM, 5500, True))
        first = live.Watch(self.learned, SETTING, 5, self.watch.facts)
        first.replay, here = self.watch.replay, t.part(self.pairs, T, T + 20)
        first.add(here, *live.decide(here, self.learned, SETTING), 1026.5)
        a = first.snapshot(1030.0)["alert"]
        self.assertEqual((a["signal"], a["sources"]), ("P", [{"source": "bot", "flows": 3, "packets": 9000.0}]))
        self.assertGreater(a["times"], a["limit"])

    def test_the_limit_on_the_page_is_the_limit_of_the_rule(self):
        for x, column in (("F", "flows"), ("P", "packets")):
            for address in (VICTIM, "busy", "never seen"):
                usual, above = self.watch.in_counts(address, x)
                self.assertGreater(above, usual)
                for value, wanted in ((above * 0.999, False), (above * 1.001, True)):
                    row = pd.DataFrame([{"start": T, "address": address, "flows": 0.0, "packets": 0.0, "sources": 1, column: value}])
                    self.assertEqual(bool(t.alerts(row, t.relatives(row, self.learned), self.learned, SETTING)[0]), wanted)

    def test_quiet_window_after_an_alert_is_shown_as_quiet(self):
        here = pd.DataFrame([(T + 30, "busy", "user", 100, 200.0)], columns=live.PAIR)
        self.watch.add(here, *live.decide(here, self.learned, SETTING), 1046.5)
        s = self.watch.snapshot(1050.0)
        self.assertEqual((s["focus"]["address"], s["focus"]["now"], s["focus"]["alert"]), (VICTIM, 0, False))
        self.assertEqual(s["alert"]["windows"], 2)

    def test_part_of_a_stretch(self):
        self.assertEqual(replay.piece("http"), replay.stretch("http"))
        start, end = replay.piece("udp", "13:13:30", "13:18:00")
        self.assertEqual(end - start, 270)
        for wrong in (("13:13:35", None), ("13:00", None), (None, "13:30"), ("13:18", "13:18")):
            with self.assertRaises(SystemExit):
                replay.piece("udp", *wrong)

    def test_page_is_served_and_needs_no_other_host(self):
        server = dashboard.serve(self.watch, 0, live.PAGE)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        url = f"http://127.0.0.1:{server.server_address[1]}"
        self.assertEqual(json.load(urllib.request.urlopen(url + "/state"))["alert"]["address"], VICTIM)
        page = urllib.request.urlopen(url + "/").read().decode()
        self.assertIn("nothing is blocked", page)
        self.assertNotIn("https://", page)

    def test_message_carries_the_end_and_no_label(self):
        self.assertEqual(json.loads(replay.message(1519121634000556, "a", "b", 3)), {"time": 1519121634000556, "address": "a", "source": "b", "packets": 3.0})
        self.assertEqual(replay.stretch("udp")[1] - replay.stretch("udp")[0], 600)


if __name__ == "__main__":
    unittest.main()
