"""Run: docker compose run --rm spark python -m unittest discover -s tests -v"""
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import crash_test  # noqa: E402
import ledger  # noqa: E402


class CrashTest(unittest.TestCase):
    def test_every_flow_is_accounted_for(self):
        sent = [f"r-{i}" for i in range(6)]
        rows = [["r-0", 1, 1, 1.0, 0.5], ["r-1", 1, 0, 1.0, 0.7], ["r-1", 1, 0, 1.0, 9.0], ["r-1", 1, 0, 0.0, 9.0],
                ["r-5", 2, 1, 0.0, 0.9]]
        out = crash_test.account(sent, rows)
        self.assertEqual((out["sent"], out["lines_in_ledger"], out["lost"]), (6, 5, 3))
        self.assertEqual(out["lost_places_in_replay"], [[2, 4]])
        self.assertEqual((out["flows_scored_twice_or_more"], out["extra_scores"]), (1, 2))
        self.assertEqual(out["repeats_with_another_prediction"], 1)
        self.assertEqual(out["after_removing_repeats"]["scored"], 3)
        self.assertEqual((out["missed_attacks"], out["false_alarms"], out["scored_but_never_sent"]), (1, 1, 0))
        self.assertEqual(out["seconds_from_sending_to_score"], {"median": 0.7, "maximum": 0.9})

    def test_a_line_cut_short_by_a_crash_does_not_count(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "ledger.jsonl")
            self.assertEqual(ledger.open_for_append(path), set())
            ledger.append(path, [("a", 0, 1, 1.0, 0.1), ("b", 0, 1, 1.0, 0.1)])
            with open(path, "a") as f:
                f.write('["c", 1, 1')
            self.assertEqual(ledger.open_for_append(path), {"a", "b"})
            ledger.append(path, [("c", 1, 1, 1.0, 5.0)])
            good, broken = ledger.read(path)
            self.assertEqual(([r[0] for r in good], broken), (["a", "b", "c"], 1))


if __name__ == "__main__":
    unittest.main()
