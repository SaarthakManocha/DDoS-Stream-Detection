"""T16, step 1: everything the live alert needs from the raw 20-02 file. Run once.

Run: docker compose run --rm spark python src/prepare_alert.py

Writes to data/live_alert:
  baseline.json    the limit and each address's calm level, from the offline calm period (as in T15)
  flows.parquet    every raw flow from --start to --end in time order, for src/replay_crowd.py
  offline.parquet  the offline counts and alerts of the same stretch, to compare the live run with
"""
import argparse
import json
import os

from pyspark.sql import SparkSession, functions as F

from watch_crowd import DAYS, SECONDS, baseline, clock, count_windows, facts, flag, read_flows

DAY, MIDNIGHT = "20-02", 1519084800  # 20 February 2018, 00:00


def seconds(text):
    """"10:12" or "10:12:30" -> seconds since 1970, on 20-02."""
    h, m, s = [*map(int, text.split(":")), 0][:3]
    return MIDNIGHT + 3600 * h + 60 * m + s


def missed_flood(path):
    """The flood that the T15 rule missed, from T15's own report."""
    with open(path) as f:
        episode = json.load(f)["days"][DAY]["episodes"][1]
    return {"from": episode["first_attack_flow"], "windows": episode["attack_windows"],
            "caught": episode["attack_windows_caught"], "most_flows": episode["flows_per_attack_window"]["most"]}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="10:10")
    ap.add_argument("--end", default="10:20")
    ap.add_argument("--out", default="data/live_alert")
    ap.add_argument("--t15-report", default="docs/results/watch_crowd.json")
    ap.add_argument("--driver-memory", default="3g")
    args = ap.parse_args()
    start, end = seconds(args.start), seconds(args.end)
    spark = (SparkSession.builder.appName("prepare_alert").master("local[*]")
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "16").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    os.makedirs(args.out, exist_ok=True)

    flows = read_flows(spark, DAYS[DAY], DAY)
    r = facts(flows)
    begin, calm_end = (int(r[c] // SECONDS * SECONDS) for c in ("first", "first_attack"))
    windows = count_windows(flows).cache()
    per_address, limit = baseline(windows.where(F.col("start") < calm_end), (calm_end - begin) // SECONDS)
    calm = {x["address"]: [x["mean"], x["std"]] for x in per_address.collect()}
    with open(f"{args.out}/baseline.json", "w") as f:
        json.dump({"day": DAY, "calm_from": clock(begin), "calm_to": clock(calm_end), "limit": limit,
                   "missed_flood": missed_flood(args.t15_report), "addresses": calm}, f)

    stretch = flag(windows, per_address, limit).where((F.col("start") >= start) & (F.col("start") < end))
    stretch.toPandas().sort_values(["start", "address"]).to_parquet(f"{args.out}/offline.parquet")
    # Flows of one second keep the order they have in the file.
    replay = (flows.withColumn("time", F.col("time").cast("long")).withColumn("_place", F.monotonically_increasing_id())
              .where((F.col("time") >= start) & (F.col("time") < end))
              .orderBy("time", "_place").select("time", "address", "is_attack").toPandas())
    replay.to_parquet(f"{args.out}/flows.parquet")
    print(f"Limit {limit:.0f} flows in {SECONDS} s, calm level of {len(calm):,} addresses; "
          f"{len(replay):,} flows from {args.start} to {args.end} saved in {args.out}")
    spark.stop()


if __name__ == "__main__":
    main()
