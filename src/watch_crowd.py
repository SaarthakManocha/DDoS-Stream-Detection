"""T15: count flows per target address in 10-second windows and flag unusual jumps. No model is trained.

Run: docker compose run --rm spark python src/watch_crowd.py [--days 20-02]

Uses the raw CSVs, because sampling destroys rates. A window is flagged if its count is above BOTH
  1. mean + 3 standard deviations of that address's own calm windows (empty ones count as zero;
     an address never seen in the calm period skips this condition), and
  2. the 99.9th percentile of all non-empty address-windows of the calm period.
Calm period: the day's traffic before its first attack flow. Labels are used only to find it and to
score the alerts. A day with less than 10 calm minutes is not scored. No randomness, so no seed.
"""
import argparse
import datetime
import json
import os
import sys

from pyspark.sql import SparkSession, functions as F

from prepare_data import clean_name, find_csvs

SECONDS = 10
WINDOW = f"{SECONDS} seconds"
SIGMAS = 3
PERCENTILE = 0.999
MIN_CALM = 600          # seconds
EPISODE_GAP = 600       # attack windows further apart than this belong to separate episodes
BUSY = 0.1              # a minute is busy if it has at least this share of the calm period's median flows
DAYS = {"20-02": "data/raw_ids2018", "01-12": "data/raw", "03-11": "data/raw"}
# 20-02 has a 12-hour clock without AM/PM. Its hours are 8 to 12, then 1 to 7. The capture starts at 08:28: the
# minutes stamped 08:00 to 08:27 hold 8 to 62 flows each, like the end of the evening, and 08:28 holds 15,680.
CAPTURE_START = {"20-02": "08:28:00"}


def event_time(day):
    if day not in CAPTURE_START:
        return F.to_timestamp("timestamp")
    t = F.to_timestamp("timestamp", "dd/MM/yyyy HH:mm:ss")
    return F.when(F.date_format(t, "HH:mm:ss") < CAPTURE_START[day], t + F.expr("INTERVAL 12 HOURS")).otherwise(t)


def read_flows(spark, folder, day):
    """time, address (the flow's destination), protocol and is_attack of every raw flow."""
    flows = None
    for path in find_csvs(os.path.join(folder, day)):
        df = spark.read.csv(path, header=True)
        df = df.toDF(*[clean_name(c) for c in df.columns])
        address = "dst_ip" if "dst_ip" in df.columns else "destination_ip"
        label = F.lower(F.trim("label"))
        df = df.select(event_time(day).alias("time"), F.trim(address).alias("address"), "protocol",
                       F.when(F.length(label) > 0, (label != "benign").cast("int")).alias("is_attack"))
        flows = df if flows is None else flows.unionByName(df)
    if flows is None:
        raise SystemExit(f"No CSV files for {day} under {folder}")
    return flows


def count_windows(flows):
    """The only step that sees single flows. It works the same on a stream."""
    return (flows.groupBy(F.window("time", WINDOW).alias("w"), "address")
            .agg(F.count("*").alias("flows"), F.sum("is_attack").alias("attack_flows"),
                 F.min(F.when(F.col("is_attack") == 1, F.col("time"))).alias("first_attack"))
            .select(F.col("w.start").cast("long").alias("start"), "address", "flows", "attack_flows",
                    F.col("first_attack").cast("double").alias("first_attack")))


def baseline(calm, n_windows):
    """Each address's mean and standard deviation over all calm windows, and the overall percentile."""
    mean = F.sum("flows") / n_windows
    per_address = calm.groupBy("address").agg(
        mean.alias("mean"),
        F.sqrt(F.greatest(F.sum(F.col("flows") * F.col("flows")) / n_windows - mean * mean, F.lit(0.0))).alias("std"))
    limit = calm.agg(F.expr(f"percentile(flows, {PERCENTILE})")).first()[0]
    return per_address, limit


def flag(windows, per_address, limit):
    own = F.col("mean") + SIGMAS * F.col("std")
    return (windows.join(per_address, "address", "left")
            .withColumn("flagged", F.coalesce(F.col("flows") > own, F.lit(True)) & (F.col("flows") > limit)))


def ratio(a, b, digits=4):
    return round(a / b, digits) if b else None


def clock(seconds):
    return datetime.datetime.fromtimestamp(seconds, datetime.timezone.utc).strftime("%H:%M:%S")


def judge(attack):
    """Score a table of attack windows (pandas), one row per address and window."""
    first, hits = attack["first_attack"].min(), attack[attack["flagged"]]
    return {"first_attack_flow": clock(first), "last_attack_window": clock(attack["start"].max()),
            "attack_windows": len(attack), "attack_windows_caught": len(hits),
            "share_of_windows_caught": ratio(len(hits), len(attack)),
            "attack_flows": int(attack["attack_flows"].sum()),
            "attack_flows_in_flagged_windows": int(hits["attack_flows"].sum()),
            "share_of_flows_in_flagged_windows": ratio(hits["attack_flows"].sum(), attack["attack_flows"].sum()),
            # A window can raise an alert only once it is over.
            "seconds_to_first_alert": round(hits["start"].min() + SECONDS - first, 3) if len(hits) else None}


def episodes(attack):
    starts = attack["start"].drop_duplicates().sort_values()
    number = dict(zip(starts, (starts.diff() > EPISODE_GAP).cumsum()))
    return [part for _, part in attack.groupby(attack["start"].map(number))]


def score_day(windows, first_flow, first_attack):
    """Everything after the calm period. windows is the output of count_windows."""
    begin, end = int(first_flow // SECONDS * SECONDS), int(first_attack // SECONDS * SECONDS)
    n_calm = (end - begin) // SECONDS
    calm = windows.where(F.col("start") < end)
    per_address, limit = baseline(calm, n_calm)
    flagged = flag(windows, per_address, limit).cache()
    after = flagged.where(F.col("start") >= end)
    is_attack = F.col("attack_flows") > 0
    attack = after.where(is_attack).toPandas()
    false = after.where(~is_attack & F.col("flagged")).toPandas()

    # Whole-network flows per minute decide which minutes are busy, so the quiet evening cannot hide false alarms.
    minutes = windows.groupBy((F.floor(F.col("start") / 60) * 60).alias("minute")).agg(
        F.sum("flows").alias("flows")).toPandas().set_index("minute")["flows"]
    usual = float(minutes[(minutes.index >= begin) & (minutes.index + 60 <= end)].median())
    later = minutes[minutes.index + 60 > end]
    busy = set(later[later >= BUSY * usual].index)
    hours, busy_hours = (windows.agg(F.max("start")).first()[0] + SECONDS - end) / 3600, len(busy) / 60
    in_busy = int((false["start"] // 60 * 60).isin(busy).sum())
    causes = [{"address": a, "false_alarms": len(x), "share": ratio(len(x), len(false)),
               "median_flows": float(x["flows"].median()), "most_flows": int(x["flows"].max()),
               "seen_in_calm_period": bool(x["mean"].notna().all()),
               "calm_mean": None if x["mean"].isna().all() else round(float(x["mean"].iloc[0]), 2),
               "calm_std": None if x["std"].isna().all() else round(float(x["std"].iloc[0]), 2)}
              for a, x in false.groupby("address")]
    causes.sort(key=lambda c: (-c["false_alarms"], c["address"]))
    per_hour = (false["start"] // 3600).value_counts().sort_index()
    targets = []
    for address, x in attack.groupby("address"):
        mean, std = x["mean"].iloc[0], x["std"].iloc[0]
        targets.append({"address": address, "attack_windows": len(x), "caught": int(x["flagged"].sum()),
                        "attack_flows": int(x["attack_flows"].sum()),
                        "calm_mean": None if mean != mean else round(float(mean), 2),
                        "calm_std": None if std != std else round(float(std), 2)})
    out = {
        "baseline": {"calm_windows": n_calm, "addresses": per_address.count(),
                     "address_windows": calm.count(), "percentile_limit": round(float(limit), 3),
                     "median_flows_per_minute": usual,
                     "alerts_inside_the_calm_period_itself": flagged.where(
                         (F.col("start") < end) & F.col("flagged")).count()},
        "whole_day": judge(attack),
        "episodes": [{**judge(x), "flows_per_attack_window": {
            "least": int(x["flows"].min()), "median": float(x["flows"].median()), "most": int(x["flows"].max())}}
            for x in episodes(attack)],
        "targets": sorted(targets, key=lambda t: -t["attack_flows"]),
        "false_alarms": {
            "count": len(false), "scored_hours": round(hours, 3), "per_hour": ratio(len(false), hours, 2),
            "count_in_busy_minutes": in_busy, "busy_hours": round(busy_hours, 3),
            "per_busy_hour": ratio(in_busy, busy_hours, 2),
            "other_address_windows_after_calm": after.where(~is_attack).count(),
            "per_clock_hour": {clock(h * 3600)[:5]: int(n) for h, n in per_hour.items()},
            "addresses": len(causes), "worst_addresses": causes[:10]}}
    flagged.unpersist()
    return out


def facts(flows):
    """First flow, first attack flow and the size of the calm period. Stops on anything unreadable."""
    r = flows.agg(F.count("*").alias("flows"), F.sum("is_attack").alias("attack_flows"),
                  F.sum(F.col("time").isNull().cast("int")).alias("no_time"),
                  F.sum((F.coalesce(F.length("address"), F.lit(0)) == 0).cast("int")).alias("no_address"),
                  F.sum(F.col("is_attack").isNull().cast("int")).alias("no_label"),
                  F.min("time").cast("double").alias("first"),
                  F.min(F.when(F.col("is_attack") == 1, F.col("time"))).cast("double").alias("first_attack")).first()
    if r["no_time"] or r["no_address"] or r["no_label"]:
        raise SystemExit(f"Unreadable flows: {r['no_time']} times, {r['no_address']} addresses, {r['no_label']} labels")
    if r["first_attack"] is None:
        raise SystemExit("No attack flow on this day")
    return r


def run_day(spark, folder, day):
    flows = read_flows(spark, folder, day)
    r = facts(flows)
    calm = r["first_attack"] - r["first"]
    out = {"flows": r["flows"], "attack_flows": r["attack_flows"], "first_flow": clock(r["first"]),
           "first_attack_flow": clock(r["first_attack"]), "calm_seconds": round(calm, 3), "scored": calm >= MIN_CALM}
    if not out["scored"]:
        out["reason"] = f"calm period shorter than {MIN_CALM // 60} minutes"
        return out
    windows = count_windows(flows).cache()
    out.update(score_day(windows, r["first"], r["first_attack"]))
    windows.unpersist()
    out["attack_flows_by_hour_protocol_and_target"] = [
        {**x.asDict(), "hour": clock(x["hour"])[:5]} for x in flows.where("is_attack = 1").groupBy(
            F.date_trunc("hour", "time").cast("long").alias("hour"), "protocol", "address")
        .agg(F.count("*").alias("flows")).orderBy("hour", F.desc("flows")).collect()]
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", nargs="+", choices=list(DAYS), default=list(DAYS))
    ap.add_argument("--raw", help="read every day from this folder instead (for tests)")
    ap.add_argument("--report", default="docs/results/watch_crowd.json")
    ap.add_argument("--driver-memory", default="3g")
    args = ap.parse_args()
    spark = (SparkSession.builder.appName("watch_crowd").master("local[*]")
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "16").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(), "seed": None,
              "rule": {"window_seconds": SECONDS, "standard_deviations": SIGMAS, "percentile": PERCENTILE,
                       "minimum_calm_seconds": MIN_CALM}, "days": {}}
    for day in args.days:
        report["days"][day] = run_day(spark, args.raw or DAYS[day], day)
        print(f"\n===== {day} =====\n{json.dumps(report['days'][day], indent=1)}", flush=True)
    os.makedirs(os.path.dirname(args.report), exist_ok=True)
    with open(args.report, "w") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    print(f"Saved {args.report}")
    spark.stop()


if __name__ == "__main__":
    main()
