"""Stage 1: CICDDoS2019 CSVs -> sampled, cleaned Parquet.

Keeps every benign flow and at most --per-attack flows of each attack type per day.
Identifier columns are kept for replay and the block list; exclude them when training.
"""
import argparse
import glob
import os
import re

from pyspark.sql import SparkSession, functions as F

TEXT_COLS = {"flow_id", "source_ip", "destination_ip", "timestamp", "simillarhttp", "label"}


def clean_name(name):
    return re.sub(r"[^0-9a-z]+", "_", name.strip().lower()).strip("_")


def read_day(spark, folder):
    """Read each file by its own header, so column order cannot silently shift."""
    paths = sorted(glob.glob(os.path.join(folder, "**", "*.csv"), recursive=True))
    if not paths:
        raise SystemExit(f"No CSV files under {folder}")
    day = None
    for path in paths:
        df = spark.read.csv(path, header=True)
        df = df.toDF(*[clean_name(c) for c in df.columns])
        day = df if day is None else day.unionByName(df, allowMissingColumns=True)
    return day


def prepare(df, day):
    df = df.drop(*[c for c in df.columns if c == "" or c.startswith("unnamed")])
    for c in df.columns:
        if c not in TEXT_COLS:
            x = F.col(c).cast("double")
            # "Infinity" and "NaN" occur in the rate columns; treat them as missing.
            bad = F.isnan(x) | (F.abs(x) == float("inf"))
            df = df.withColumn(c, F.when(~bad, x))
    # The two days spell labels differently (DrDoS_UDP vs UDP, UDP-lag vs UDPLag).
    attack = F.regexp_replace(F.lower(F.trim("label")), r"^drdos_|[-_ ]", "")
    return (df.withColumn("attack", attack)
              .withColumn("is_attack", (F.col("attack") != "benign").cast("int"))
              .withColumn("day", F.lit(day)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", default="data/raw")
    ap.add_argument("--out", default="data/processed")
    ap.add_argument("--per-attack", type=int, default=100_000)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("prepare").master("local[*]")
             .config("spark.driver.memory", "5g")
             .config("spark.sql.shuffle.partitions", "64")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    report = ["day,attack,raw_rows,kept_rows"]
    for day in ("01-12", "03-11"):
        df = prepare(read_day(spark, os.path.join(args.raw, day)), day)
        counts = {r["attack"]: r["count"] for r in df.groupBy("attack").count().collect()}
        fractions = {a: 1.0 if a == "benign" else min(1.0, args.per_attack / n)
                     for a, n in counts.items()}
        out = os.path.join(args.out, f"day={day}")
        df.sampleBy("attack", fractions, args.seed).drop("day").write.mode("overwrite").parquet(out)
        kept = {r["attack"]: r["count"]
                for r in spark.read.parquet(out).groupBy("attack").count().collect()}
        report += [f"{day},{a},{n},{kept.get(a, 0)}" for a, n in sorted(counts.items())]

    with open(args.out.rstrip("/") + "_counts.csv", "w") as f:
        f.write("\n".join(report) + "\n")
    print("\n".join(report))
    spark.stop()


if __name__ == "__main__":
    main()
