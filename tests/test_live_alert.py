"""Run: docker compose run --rm spark python -m unittest discover -s tests -v"""
import json
import os
import sys
import unittest
import urllib.request

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import dashboard  # noqa: E402
import live_alert  # noqa: E402
from prepare_alert import seconds  # noqa: E402
from replay_crowd import due_times  # noqa: E402

T = seconds("10:12")
MISSED = {"from": "13:14:17", "windows": 56, "caught": 0, "most_flows": 25}


def row(start, address, flows, attack=0, flagged=False, mean=1.0, first=None):
    return {"start": start, "address": address, "flows": flows, "attack_flows": attack, "first_attack": first,
            "mean": mean, "std": 1.0, "own_limit": mean and mean + 3, "flagged": flagged}


class LiveAlert(unittest.TestCase):
    def setUp(self):
        self.crowd = live_alert.Crowd(683.0, MISSED, 5)
        self.crowd.replay = {"start": T, "end": T + 240, "speed": 1, "wall_start": 1000.0, "flows": 0}
        self.crowd.add([row(T, "dns", 900, mean=800.0), row(T, "victim", 2)], now=1016.0)
        self.crowd.add([row(T + 20, "victim", 1500, 1498, True, first=T + 14.0), row(T + 20, "new", 1, mean=None)], now=1037.5)

    def test_data_time_and_replay_time(self):
        self.assertEqual(T, 1519121520)
        self.assertEqual(live_alert.clock(seconds("10:12:30")), "10:12:30")
        self.assertEqual(list(due_times(pd.Series([T, T, T + 1]), T, 2)), [0.0, 0.25, 0.5])

    def test_alert_times(self):
        self.assertEqual(self.crowd.delays, {T: 6.0, T + 20: 7.5})
        s = self.crowd.snapshot(1040.0)
        self.assertEqual((s["alert"]["address"], s["alert"]["from"], s["alert"]["replay_clock"]),
                         ("victim", "10:12:20", "10:12:37"))
        self.assertEqual(s["alert"]["seconds_after_first_attack"], 23.5)
        self.assertEqual(s["series"], [["10:12:00", 2], ["10:12:10", 0], ["10:12:20", 1500]])
        self.assertEqual([t["address"] for t in s["targets"]], ["victim", "new"])
        # An alert on another address is not counted as the victim's.
        self.crowd.add([row(T + 30, "victim", 1500, 1500, True), row(T + 30, "dns", 900, 0, True)], now=1047.0)
        alert = self.crowd.snapshot(1050.0)["alert"]
        self.assertEqual((alert["address"], alert["windows"], alert["others"]), ("victim", 2, [("dns", 1)]))

    def test_page_explains_a_busy_target_without_an_alert(self):
        crowd = live_alert.Crowd(683.0, MISSED, 5)
        crowd.replay = self.crowd.replay
        seen = []
        for i, flows in enumerate((600, 900, 500)):
            crowd.add([row(T + 10 * i, "dns", flows, mean=1900.0), row(T + 10 * i, "victim", 2)], now=1016.0 + 10 * i)
            s = crowd.snapshot(1016.0 + 10 * i)
            seen.append((s["focus"], s["own_limit"], s["busy"]))
        self.assertEqual(seen, [("dns", 1903.0, None), ("dns", 1903.0, "now"), ("dns", 1903.0, "earlier")])
        s = self.crowd.snapshot(1040.0)  # with an alert the chart shows the alerted address
        self.assertEqual((s["focus"], s["own_limit"], s["busy"]), ("victim", 4.0, None))

    def test_comparison_finds_every_kind_of_difference(self):
        offline = pd.DataFrame([row(T, "dns", 900), row(T, "victim", 2), row(T + 20, "victim", 1500, 1498, True),
                                row(T + 20, "new", 1), row(T + 300, "later", 5)])
        same = live_alert.compare(self.crowd.rows, offline, T, T + 240)
        self.assertTrue(same["identical"] and same["same_alerts"])
        self.assertEqual((same["alerts_live"], same["attack_windows_caught_live"], same["false_alarms_live"]), (1, 1, 0))
        # A replay that starts at 10:12:03 leaves the window of 10:12:00 out.
        self.assertTrue(live_alert.compare(self.crowd.rows, offline, T + 3, T + 240)["first_window_left_out"])
        offline.loc[1, "flows"] = 3
        offline.loc[2, "flagged"] = False
        bad = live_alert.compare(self.crowd.rows, offline.drop(index=3), T, T + 240)
        self.assertEqual((bad["different_counts"], bad["only_live"], bad["same_alerts"], bad["identical"]), (1, 1, False, False))

    def test_page_shows_the_missed_flood_and_needs_no_other_host(self):
        server = dashboard.serve(self.crowd, 0, live_alert.PAGE)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        url = f"http://127.0.0.1:{server.server_address[1]}"
        self.assertEqual(json.load(urllib.request.urlopen(url + "/state"))["missed"], MISSED)
        page = urllib.request.urlopen(url + "/").read().decode()
        self.assertIn("What this rule missed the same day", page)
        self.assertNotIn("https://", page)


if __name__ == "__main__":
    unittest.main()
