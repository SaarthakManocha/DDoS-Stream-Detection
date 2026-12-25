"""What does each part of the T15 rule do on its own? A diagnosis made after T15 was scored, not a new test.

Run: docker compose run --rm spark python src/compare_rules.py

20-02 only, same windows, calm period and attack windows as watch_crowd.py. Four rules:
  network_z    z-score of the whole network's flow count above 3, closest to the paper's equation 4
  address_z    z-score above 3 per target address; one never seen in the calm period is always flagged
  percentile   above the 99.9th percentile of the calm address-windows
  both         address_z and percentile: the T15 rule
The paper gives no cut-off, window length or per-address use, so 3 and 10 seconds are our choices.
"""
import argparse
import datetime
import json
import os
import sys

from pyspark.sql import SparkSession, functions as F

from watch_crowd import DAYS, EPISODE_GAP, SECONDS, SIGMAS, baseline, count_windows, facts, read_flows

DAY = "20-02"
ATTACKS = ("http_flood", "udp_flood")  # the two episodes of 20-02, in time order


def network_windows(windows):
    """Whole-network counts, in the same columns, so that baseline() can be used on them."""
    return (windows.groupBy("start").agg(F.sum("flows").alias("flows"), F.sum("attack_flows").alias("attack_flows"))
            .withColumn("address", F.lit("whole network")))


def with_rules(windows, end, n_calm):
    """The windows after the calm period, one true or false column per rule."""
    stats, limit = baseline(windows.where(F.col("start") < end), n_calm)
    z = F.col("flows") > F.col("mean") + SIGMAS * F.col("std")
    return (windows.where(F.col("start") >= end).join(stats, "address", "left")
            .withColumn("seen", F.col("mean").isNotNull())
            .withColumn("z", F.coalesce(z, F.lit(True)))
            .withColumn("percentile", F.col("flows") > limit)
            .withColumn("both", F.col("z") & F.col("percentile"))), limit


def second_episode(windows):
    """Start of the first attack window that comes after a long gap without one."""
    starts = sorted(r[0] for r in windows.where("attack_flows > 0").select("start").distinct().collect())
    later = [b for a, b in zip(starts, starts[1:]) if b - a > EPISODE_GAP]
    if len(later) != 1:
        raise SystemExit(f"Expected two attack episodes, found {len(later) + 1}")
    return later[0]


def tally(df, rule, second, unit):
    attack, said = F.col("attack_flows") > 0, F.col(rule)
    first = F.col("start") < second

    def count(condition):
        return F.sum(condition.cast("int"))
    r = df.agg(count(attack & first), count(attack & first & said), count(attack & ~first),
               count(attack & ~first & said), count(~attack & said), count(~attack & said & ~F.col("seen")),
               count(~attack)).first()
    return {ATTACKS[0]: {"windows": r[0], "caught": r[1]}, ATTACKS[1]: {"windows": r[2], "caught": r[3]},
            "false_alarms": r[4], "false_alarms_on_addresses_never_seen_in_calm_period": r[5],
            "windows_without_attack": r[6], "false_alarm_unit": unit}


def compare(windows, first_flow, first_attack):
    begin, end = int(first_flow // SECONDS * SECONDS), int(first_attack // SECONDS * SECONDS)
    n_calm, second = (end - begin) // SECONDS, second_episode(windows)
    network, _ = with_rules(network_windows(windows), end, n_calm)
    address, limit = with_rules(windows, end, n_calm)
    address = address.cache()
    out = {"calm_windows": n_calm, "percentile_limit": limit, "rules": {
        "network_z": tally(network, "z", second, "network windows"),
        **{name: tally(address, column, second, "address-windows")
           for name, column in (("address_z", "z"), ("percentile", "percentile"), ("both", "both"))}}}
    address.unpersist()
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--report", default="docs/results/compare_rules.json")
    ap.add_argument("--driver-memory", default="3g")
    args = ap.parse_args()
    spark = (SparkSession.builder.appName("compare_rules").master("local[*]")
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "16").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    flows = read_flows(spark, DAYS[DAY], DAY)
    r = facts(flows)
    windows = count_windows(flows).cache()
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(), "seed": None,
              "day": DAY, "note": "diagnosis made after T15 was scored", **compare(windows, r["first"], r["first_attack"])}
    os.makedirs(os.path.dirname(args.report), exist_ok=True)
    with open(args.report, "w") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    print(json.dumps(report, indent=1))
    spark.stop()


if __name__ == "__main__":
    main()
