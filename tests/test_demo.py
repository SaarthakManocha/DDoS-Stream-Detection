"""Run: docker compose run --rm --no-deps spark python -m unittest discover -s tests -p "test_demo.py" """
import os
import socket
import sys
import tempfile
import unittest

sys.path[:0] = [os.path.join(os.path.dirname(__file__), "..", "src"), os.path.join(os.path.dirname(__file__), "..")]
import dashboard  # noqa: E402
import demo  # noqa: E402
import stream_score  # noqa: E402


class Checks(unittest.TestCase):
    def test_memory_as_docker_writes_it(self):
        self.assertAlmostEqual(demo.gib("512MiB"), 0.5)
        self.assertAlmostEqual(demo.gib("1.5GiB "), 1.5)
        self.assertEqual(demo.gib("0B"), 0)

    def test_missing_files_name_the_script_that_makes_them(self):
        with tempfile.TemporaryDirectory() as folder:
            self.assertEqual({script for _, script in demo.missing([2], folder)}, {"src/prepare_alert.py"})
            os.makedirs(os.path.join(folder, demo.ALERT))
            for name in ("baseline.json", "offline.parquet"):
                open(os.path.join(folder, demo.ALERT, name), "w").close()
            self.assertEqual(demo.missing([2], folder), [(f"{demo.ALERT}/flows.parquet", "src/prepare_alert.py")])
            self.assertEqual(len(demo.missing([1, 2], folder)), len(demo.NEEDED[1]) + 1)

    def test_a_used_port_is_noticed(self):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            s.listen()
            port = s.getsockname()[1]
            self.assertFalse(demo.port_free(port))
        self.assertTrue(demo.port_free(port))

    def test_a_failing_command_becomes_a_plain_problem(self):
        self.assertEqual(demo.run(sys.executable, "-c", "print(1)").strip(), "1")
        with self.assertRaises(demo.Problem):
            demo.run(sys.executable, "-c", "raise SystemExit(3)")
        with self.assertRaises(demo.Problem):
            demo.run(sys.executable, "-c", "import time; time.sleep(20)", timeout=0.5)


class Page(unittest.TestCase):
    def test_warm_up_is_shown_and_not_counted(self):
        totals = dashboard.Totals()
        self.assertEqual(totals.snapshot(1.0)["warm_up"], 0)
        totals.warm_up = 2000
        s = totals.snapshot(1.0)
        self.assertEqual((s["warm_up"], s["scored"]), (2000, 0))

    def test_risk_stands_above_the_charts(self):
        with open(dashboard.PAGE, encoding="utf-8") as f:
            page = f.read()
        self.assertLess(page.index('id="response"'), page.index('id="ratechart"'))
        self.assertLess(page.index('id="ratechart"'), page.index('id="blocklist"'))

    def test_a_replayed_flow_never_looks_like_a_warm_up_flow(self):
        self.assertFalse("a1b2c3d4-17".startswith(stream_score.WARM))
        self.assertTrue(f"{stream_score.WARM}17".startswith(stream_score.WARM))


if __name__ == "__main__":
    unittest.main()
