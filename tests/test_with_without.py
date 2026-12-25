"""Run: docker compose run --rm spark python -m unittest tests.test_with_without -v"""
import json
import os
import sys
import tempfile
import time
import unittest

from pyspark.sql import SparkSession

sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import comparison_tables  # noqa: E402
import prepare_comparison as pc  # noqa: E402
import replay  # noqa: E402
import stream_vs_batch as sb  # noqa: E402
import training_times as tt  # noqa: E402
from paper_models import FEATURES, MODELS  # noqa: E402
from test_paper_models import rows as made_up  # noqa: E402


class WithWithoutTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "2").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_samples_are_exact_and_nested(self):
        df = self.spark.createDataFrame([(i, int(i % 5 > 0)) for i in range(1000)], "id int, is_attack int")
        found = {share: rows.collect() for share, rows in pc.nested_samples(df, [10, 50, 100], 42)}
        ids = {s: {r["id"] for r in rows} for s, rows in found.items()}
        self.assertEqual([len(ids[s]) for s in (10, 50, 100)], [100, 500, 1000])
        self.assertEqual(sum(r["is_attack"] for r in found[10]), 80)
        self.assertTrue(ids[10] < ids[50] < ids[100])

    def test_picked_flows_get_unique_ids(self):
        got = [r["replay_id"] for r in pc.pick(self.spark.range(500), 60, 42).collect()]
        self.assertEqual(set(got), {f"t20-{i}" for i in range(60)})

    def test_replay_keeps_an_id_that_is_there(self):
        self.assertEqual(json.loads(replay.with_id('{"a": 1, "replay_id": "t20-7"}', "x-0"))["replay_id"], "t20-7")
        self.assertEqual(json.loads(replay.with_id('{"a": 1}', "x-0")), {"a": 1, "replay_id": "x-0"})

    def test_compare_goes_by_id_not_by_order(self):
        batch = {"t20-0": (1, 1.0), "t20-1": (0, 0.0), "t20-2": (1, 0.0)}
        lines = [["t20-2", 0, 1, 0.0, 0.5], ["t20-0", 0, 1, 1.0, 0.4], ["t20-1", 1, 0, 1.0, 2.0]]
        r = sb.compare(batch, lines)
        self.assertEqual((r["different_predictions"], r["flows_with_another_prediction"]), (1, ["t20-1"]))
        self.assertEqual((r["batch"]["false_alarms"], r["stream"]["false_alarms"], r["stream"]["missed_attacks"]), (0, 1, 1))
        self.assertEqual((r["delay_seconds"]["median"], r["delay_seconds"]["largest"]), (0.5, 2.0))
        with self.assertRaises(SystemExit):
            sb.compare(batch, lines[:2])

    def test_a_fit_that_takes_too_long_is_killed(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "events")
            code = ("import json,sys,time\nf=open(sys.argv[1],'a')\n"
                    "for e in ({'event':'start','model':'a','share':10},{'event':'done','model':'a','share':10},"
                    "{'event':'start','model':'b','share':10}):\n f.write(json.dumps(e)+'\\n')\nf.flush()\ntime.sleep(60)")
            start = time.time()
            events, killed = tt.watch([sys.executable, "-c", code, path], path, 1)
            self.assertLess(time.time() - start, 20)
            self.assertEqual((len(events), killed), (3, ("b", 10)))

    def test_all_models_train_without_spark_and_the_tables_are_written(self):
        """Both sides on made-up rows, through the same files and events as the real run."""
        with tempfile.TemporaryDirectory() as folder:
            schema = ", ".join(f"{c} double" for c in FEATURES) + ", attack string, is_attack int"
            train, test = [self.spark.createDataFrame(made_up(n, s), schema).fillna(20.0) for n, s in ((400, 1), (80, 2))]
            for name in ("train_10", "train_100"):
                tt_rows, _ = pc.add_weights(train)
                tt_rows.write.parquet(os.path.join(folder, name))
            for name in ("test", "sample_scaled"):
                test.write.parquet(os.path.join(folder, name))
            runs = []
            for m in MODELS:
                events = os.path.join(folder, f"{m}.events")
                tt.plain_side([[m, 100]], folder, 42, events)
                done = tt.read_events(events)[-1]
                self.assertEqual((done["unseen_day"]["fp"], done["unseen_day"]["fn"]), (0, 0), m)
                runs += [{"side": side, "round": 1, "partitions": 8, **done} for side in ("plain", "spark")]
                runs.append({"side": "spark", "round": 1, "model": m, "share": "warm-up", "training_seconds": 1.0})
            for r in runs[1::3]:
                if r["model"] == "xgboost":
                    runs.append({**r, "model": "xgboost_1_thread"})
            scores = {"accuracy": 1.0, "balanced_accuracy": 1.0, "false_alarms": 0, "missed_attacks": 0}
            stream = {"flows": 80, "attacks": 60, "benign": 20, "flows_per_second": 200, "always_attack": scores,
                      "models": {m: {"batch": scores, "stream": scores, "different_predictions": 0,
                                     "delay_seconds": {"median": 1, "95th_percentile": 1, "largest": 2}} for m in MODELS}}
            text = comparison_tables.build({"runs": runs, "stopped": [], "limit_minutes": 30, "differences": tt.DIFFERENCES}, stream,
                                           {"runs": [{"side": "spark", "seed": 42, "cost": 5, **scores}]})
            for block in text.split("\n\n"):  # every row of a table has as many cells as its head
                self.assertEqual(len({line.count("|") for line in block.strip().splitlines() if line.startswith("|")} or {0}), 1, block)


if __name__ == "__main__":
    unittest.main()
