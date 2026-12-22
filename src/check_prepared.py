"""Check the prepared Parquet of one day before training on it.

Run: docker compose run --rm spark python src/check_prepared.py --day 01-12

prepare_data.py turns text that is not a number into a missing value and training fills the
gaps, so a badly parsed column would go unnoticed. This prints every column with gaps,
the time range of each attack type and any unreadable timestamp. No randomness, so no seed.
"""
import argparse
import os

from pyspark.sql import SparkSession, functions as F


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/processed")
    ap.add_argument("--day", default="01-12")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("check").master("local[*]")
             .config("spark.driver.memory", "2g").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    df = spark.read.parquet(os.path.join(args.data, f"day={args.day}")).cache()

    total = df.count()
    filled = df.agg(*[F.count(c).alias(c) for c in df.columns]).first().asDict()
    gaps = {c: total - n for c, n in filled.items() if n < total}
    print(f"\n{args.day}: {total:,} rows, {len(df.columns)} columns")
    print("Missing values: " + (", ".join(f"{c} {n:,}" for c, n in gaps.items()) or "none"))

    time = F.to_timestamp("timestamp")
    rows = (df.groupBy("attack").agg(F.count("*").alias("n"), F.min(time).alias("first"),
                                     F.max(time).alias("last"),
                                     F.sum(time.isNull().cast("int")).alias("bad"),
                                     F.avg("inbound").alias("inbound"))
            .orderBy("first").collect())
    for r in rows:
        print(f"{r['attack']:<14} {r['n']:>8,}  {str(r['first'])[:19]} to {str(r['last'])[:19]}"
              f"  unreadable times {r['bad']}  inbound {r['inbound']:.3f}")
    spark.stop()


if __name__ == "__main__":
    main()
