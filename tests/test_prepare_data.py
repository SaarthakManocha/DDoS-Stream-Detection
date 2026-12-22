"""Run: docker compose run --rm spark python -m unittest discover -s tests -v
Hand-written rows in a temporary folder; nothing is written to data/ or docs/."""
import csv
import os
import subprocess
import sys
import tempfile
import unittest

from pyspark.sql import SparkSession

SCRIPT = os.path.join(os.path.dirname(__file__), "..", "src", "prepare_data.py")


def write(path, header, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write("\n".join([header, *rows]) + "\n")


class PrepareData(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.counts = self.path("counts.csv")

    def path(self, *parts):
        return os.path.join(self.dir.name, *parts)

    def run_script(self, *extra):
        return subprocess.run(
            [sys.executable, SCRIPT, "--raw", self.path("raw"), "--out", self.path("out"),
             "--counts", self.counts, "--driver-memory", "1g", *extra],
            capture_output=True, text=True)

    def read_counts(self):
        with open(self.counts, newline="") as f:
            return {(r["day"], r["attack"]): (int(r["raw_rows"]), int(r["kept_rows"]))
                    for r in csv.DictReader(f)}

    def test_cleaning_sampling_and_single_day(self):
        write(self.path("raw", "01-12", "a.csv"), "Unnamed: 0, Source IP, Flow Bytes/s, Label",
              ["0,1.1.1.1,Infinity,DrDoS_UDP", "1,1.1.1.1,NaN,BENIGN", "2,1.1.1.1,5.5,"]
              + [f"{i},1.1.1.1,7,DrDoS_UDP" for i in range(3, 1002)])
        # Same columns in another order.
        write(self.path("raw", "01-12", "sub", "b.csv"), " Label, Flow Bytes/s, Source IP",
              ["UDP-lag,8,2.2.2.2", "BENIGN,9,2.2.2.2"])

        # The second day is absent: refuse, and say how to go on.
        both = self.run_script()
        self.assertNotEqual(both.returncode, 0)
        self.assertIn("--days", both.stderr)

        # Counts already saved for the other day must survive.
        with open(self.counts, "w") as f:
            f.write("day,attack,raw_rows,kept_rows,per_attack,seed,run_date\n"
                    "03-11,syn,10,10,100,42,2026-01-01\n")
        one = self.run_script("--days", "01-12", "--per-attack", "100")
        self.assertEqual(one.returncode, 0, one.stderr[-2000:])

        counts = self.read_counts()
        self.assertEqual(counts[("03-11", "syn")], (10, 10))
        self.assertEqual(counts[("01-12", "benign")], (2, 2))
        self.assertEqual(counts[("01-12", "udplag")], (1, 1))
        self.assertEqual(counts[("01-12", "missing_label")], (1, 0))
        raw, kept = counts[("01-12", "udp")]
        self.assertEqual(raw, 1000)
        self.assertTrue(50 < kept < 150, kept)

        spark = SparkSession.builder.master("local[2]").getOrCreate()
        self.addCleanup(spark.stop)
        df = spark.read.parquet(self.path("out"))
        self.assertFalse([c for c in df.columns if c.startswith("unnamed")])
        benign = {r["source_ip"]: (r["flow_bytes_s"], r["is_attack"])
                  for r in df.where("attack = 'benign'").collect()}
        self.assertEqual(benign, {"1.1.1.1": (None, 0), "2.2.2.2": (9.0, 0)})
        self.assertEqual(df.where("flow_bytes_s = double('Infinity')").count(), 0)


if __name__ == "__main__":
    unittest.main()
