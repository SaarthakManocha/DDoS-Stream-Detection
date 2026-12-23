"""Check how far one IP address alone separates attack from benign flows in the prepared data.

Run: docker compose run --rm spark python src/check_addresses.py

Finds the most common attack source, then counts, per day and class, the flows that have it at either
end. Benign flows are complete; attack flows are a sample. No randomness, so no seed.
"""
import argparse
import datetime
import json
import os
import sys

from pyspark.sql import SparkSession, functions as F


def count_ends(df, address):
    """Flows per day and class with the address as source, as destination, or at neither end."""
    source, destination = F.col("source_ip") == address, F.col("destination_ip") == address
    return [r.asDict() for r in df.groupBy("day", "is_attack").agg(
        F.count("*").alias("flows"), F.sum(source.cast("int")).alias("as_source"),
        F.sum((destination & ~source).cast("int")).alias("as_destination"),
        F.sum((~source & ~destination).cast("int")).alias("at_neither_end"))
        .orderBy("day", "is_attack").collect()]


def top(df, column):
    return {f"{r['day']} {r[column]}": r["count"] for r in
            df.groupBy("day", column).count().orderBy("day", F.desc("count"), column).collect()[:10]}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/processed")
    ap.add_argument("--out", default="docs/results/attack_addresses.json")
    ap.add_argument("--driver-memory", default="2g")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("check_addresses").master("local[*]")
             .config("spark.driver.memory", args.driver_memory).config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    df = (spark.read.parquet(args.data)
          .select("day", "is_attack", "source_ip", "destination_ip").cache())
    attacks = df.where("is_attack = 1")
    address = attacks.groupBy("source_ip").count().orderBy(F.desc("count")).first()["source_ip"]
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(),
              "note": "prepared sample: benign flows complete, attack flows sampled",
              "most_common_attack_source": address, "counts": count_ends(df, address),
              "attack_targets": top(attacks.where(F.col("source_ip") == address), "destination_ip"),
              "sources_of_attack_flows_towards_it":
                  top(attacks.where(F.col("destination_ip") == address), "source_ip")}
    spark.stop()
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
