"""Stage 1: CICDDoS2019 CSVs -> sampled, cleaned Parquet.

Run: docker compose run --rm spark python src/prepare_data.py [--days 01-12]

Keeps every benign flow and about --per-attack flows of each attack type per day.
Identifier columns are kept for replay and the block list; exclude them when training.
Counts go to docs/ so that they are committed. Rerunning one day keeps the other's rows.
"""
import argparse
import csv
import datetime
import glob
import os
import re

from pyspark.sql import SparkSession, functions as F

DAYS = ("01-12", "03-11")
TEXT_COLS = {"flow_id", "source_ip", "destination_ip", "timestamp", "simillarhttp", "label"}
COUNT_COLS = ["day", "attack", "raw_rows", "kept_rows", "per_attack", "seed", "run_date"]
MISSING = "missing_label"


def clean_name(name):
    return re.sub(r"[^0-9a-z]+", "_", name.strip().lower()).strip("_")


def find_csvs(folder):
    return sorted(glob.glob(os.path.join(folder, "**", "*.csv"), recursive=True))


def read_day(spark, paths):
    """Read each file by its own header, so column order cannot silently shift."""
    day = None
    for path in paths:
        df = spark.read.csv(path, header=True)
        df = df.toDF(*[clean_name(c) for c in df.columns])
        if "label" not in df.columns:
            raise SystemExit(f"No label column in {path}")
        day = df if day is None else day.unionByName(df, allowMissingColumns=True)
    return day


def number(name):
    """Text to double. "Infinity" and "NaN" occur in the rate columns; treat as missing."""
    x = F.col(name).cast("double")
    return F.when(~(F.isnan(x) | (F.abs(x) == float("inf"))), x).alias(name)


def prepare(df):
    keep = [c for c in df.columns if c and not c.startswith("unnamed")]
    # The two days spell labels differently (DrDoS_UDP vs UDP, UDP-lag vs UDPLag).
    name = F.regexp_replace(F.lower(F.trim("label")), r"^drdos_|[-_ ]", "")
    attack = F.when(F.length(name) > 0, name).otherwise(MISSING)
    # One select: a chain of 80 withColumn calls makes Spark's planning very slow.
    return (df.select(*[F.col(c) if c in TEXT_COLS else number(c) for c in keep],
                      attack.alias("attack"))
              .withColumn("is_attack", (F.col("attack") != "benign").cast("int")))


def attack_counts(df):
    return {r["attack"]: r["count"] for r in df.groupBy("attack").count().collect()}


def save_counts(path, day, rows):
    """Replace this day's rows and keep any other day's."""
    old = []
    if os.path.exists(path):
        with open(path, newline="") as f:
            old = [r for r in csv.DictReader(f) if r["day"] != day]
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, COUNT_COLS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(sorted(old + rows, key=lambda r: (r["day"], r["attack"])))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", default="data/raw")
    ap.add_argument("--out", default="data/processed")
    ap.add_argument("--counts", default="docs/processed_counts.csv")
    ap.add_argument("--days", nargs="+", choices=DAYS, default=list(DAYS))
    ap.add_argument("--per-attack", type=int, default=100_000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--driver-memory", default="3g")
    args = ap.parse_args()

    # Check every requested day first, not after an hour spent on the first one.
    files = {day: find_csvs(os.path.join(args.raw, day)) for day in args.days}
    empty = [day for day, paths in files.items() if not paths]
    if empty:
        raise SystemExit(f"No CSV files for {', '.join(empty)} under {args.raw}. "
                         "Use --days to run only the day you have.")

    spark = (SparkSession.builder.appName("prepare").master("local[*]")
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    for day, paths in files.items():
        df = prepare(read_day(spark, paths))
        counts = attack_counts(df)
        fractions = {a: 1.0 if a == "benign" else min(1.0, args.per_attack / n)
                     for a, n in counts.items() if a != MISSING}
        out = os.path.join(args.out, f"day={day}")
        # Attacks not in fractions (missing labels) are dropped.
        df.sampleBy("attack", fractions, args.seed).write.mode("overwrite").parquet(out)
        kept = attack_counts(spark.read.parquet(out))
        rows = [dict(zip(COUNT_COLS, (day, a, n, kept.get(a, 0), args.per_attack, args.seed,
                                      datetime.date.today().isoformat())))
                for a, n in sorted(counts.items())]
        save_counts(args.counts, day, rows)
        for r in rows:
            print(f"{day}  {r['attack']:<14} raw {r['raw_rows']:>11,}  kept {r['kept_rows']:>9,}")
    spark.stop()


if __name__ == "__main__":
    main()
