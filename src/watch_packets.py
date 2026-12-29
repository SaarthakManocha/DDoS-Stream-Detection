"""T18: count packets as well as flows per target address, on 20-02. No model is trained and there is no randomness.

Run: docker compose run --rm spark python src/watch_packets.py

HONEST STATUS: a repair on a known case. The idea comes from the UDP flood that T15 missed on this very day, and no other day has both addresses and
a calm period to test it on.

Everything not named here is T15's rule, used through its own functions (baseline and flag of watch_crowd.py, unchanged): raw file, corrected clock,
10-second windows, 635 calm windows, mean + 3 standard deviations of the address's own calm windows AND the 99.9th percentile of all calm
address-windows. For packets the same two conditions, on the sum of the forward packets (Tot Fwd Pkts). One packet limit, from the calm period.

Two ways to date a flow and all its packets:
  A  in the window of its start, as in T15. A best case: the packets of up to 120 seconds are counted before they were sent.
  B  in the window of its end (start + duration), when a real recorder reports the flow.
What the rules in docs/handoff.md (2026-12-28, T18) leave open was decided here, before the first run:
- The calm period ends for both ways with the last whole window before the day's first attack flow starts. In B a flow belongs to the window of its
  end, also in the calm period. B's first two minutes are a little low, because long flows from before the capture are not in the file.
- An attack window is an address-window in which an attack flow starts (A) or ends (B). Any other flagged address-window is a false alarm, also one of
  the victim's.
- The first alert is the end of the first flagged attack window of a flood, measured from the START of that flood's first attack flow, for A and B.
- "Either one" flags an address-window if one of the two rules does. An address-window flagged by both counts once; the parts are listed.
- Busy minutes, for the false alarms per busy hour, are T15's, from the flows of each way.
- "At most doubles the 37 false alarms" means at most 74, T15's number, for both ways.
The script stops unless flows alone, way A, gives T15's numbers.

--own-addresses, added after the review: how many false alarms of the packet rule are on the watched network's own addresses (172.31.x.x). A diagnosis
made after scoring. It changes no rule and only adds its own part to the report.
"""
import argparse
import datetime
import json
import os
import sys

from pyspark.sql import SparkSession, functions as F

import watch_crowd as w
from prepare_data import clean_name, find_csvs

DAY = "20-02"
T15 = "docs/results/watch_crowd.json"
FLOODS = ("http_flood", "udp_flood")  # the two episodes of 20-02, in time order
WAYS = {"A": "started", "B": "ended"}
RULES = ("flows", "packets", "either_one")
OWN = "172.31."
STATUS = "a repair on a known case: the idea comes from the UDP flood that T15 missed on this day, and no other day has addresses and a calm period"


def read_flows(spark, folder, day=DAY):
    """started, ended, address, packets and is_attack of every raw flow."""
    path, = find_csvs(os.path.join(folder, day))
    df = spark.read.csv(path, header=True)
    df = df.toDF(*[clean_name(c) for c in df.columns])
    label, seconds = F.lower(F.trim("label")), F.col("flow_duration").cast("double") / 1e6
    return (df.select(w.event_time(day).alias("started"), F.trim("dst_ip").alias("address"), F.col("tot_fwd_pkts").cast("double").alias("packets"),
                      seconds.alias("seconds"), F.when(F.length(label) > 0, (label != "benign").cast("int")).alias("is_attack"))
            .withColumn("ended", (F.col("started").cast("double") + F.col("seconds")).cast("timestamp")))


def facts(flows):
    """T15's checks, and the same for packets and durations."""
    r = w.facts(flows.withColumn("time", F.col("started")))
    fine = (F.col("packets") >= 0) & (F.col("seconds") >= 0)
    bad = flows.where(~F.coalesce(fine, F.lit(False))).count()
    if bad:
        raise SystemExit(f"{bad} flows without a readable packet count or duration")
    return r


def count_windows(flows, way):
    """T15's count with packets beside it. first_attack is the earliest START of an attack flow in the window, whatever dates the flow."""
    attack = F.col("is_attack") == 1
    return (flows.groupBy(F.window(WAYS[way], w.WINDOW).alias("w"), "address")
            .agg(F.count("*").alias("flows"), F.sum("packets").alias("packets"), F.sum("is_attack").alias("attack_flows"),
                 F.sum(F.when(attack, F.col("packets")).otherwise(0.0)).alias("attack_packets"),
                 F.min(F.when(attack, F.col("started"))).cast("double").alias("first_attack"))
            .select(F.col("w.start").cast("long").alias("start"), "address", "flows", "packets", "attack_flows", "attack_packets", "first_attack"))


def flag_all(windows, begin, end):
    """One true or false column per rule, and the limits. T15's two functions know only a column named flows, so packets are given to them under that name."""
    limits, out = {}, windows
    for name in ("flows", "packets"):
        one = windows.select("start", "address", F.col(name).cast("double").alias("flows"))
        per_address, limits[name] = w.baseline(one.where(F.col("start") < end), (end - begin) // w.SECONDS)
        flagged = w.flag(one, per_address, limits[name]).select("start", "address", F.col("mean").alias(f"{name}_mean"), F.col("std").alias(f"{name}_std"),
                                                              F.col("flagged").alias(f"says_{name}"))
        out = out.join(flagged, ["start", "address"])
    return out.withColumn("says_either_one", F.col("says_flows") | F.col("says_packets")), limits


def spread(x):
    return {"least": int(x.min()), "median": float(x.median()), "most": int(x.max())}


def judge_flood(windows, rule):
    hits, first = windows[windows[f"says_{rule}"]], windows["first_attack"].min()
    return {"windows": len(windows), "caught": len(hits), "share": w.ratio(len(hits), len(windows)),
            "first_alert": w.clock(hits["start"].min() + w.SECONDS) if len(hits) else None,
            "seconds_from_first_attack_flow_to_first_alert": round(hits["start"].min() + w.SECONDS - first, 3) if len(hits) else None}


def busy_minutes(windows, begin, end):
    """As in T15: minutes from the calm period's end on with at least a tenth of the calm period's usual flows."""
    minutes = (windows.groupBy((F.floor(F.col("start") / 60) * 60).alias("minute")).agg(F.sum("flows").alias("flows"))
               .toPandas().set_index("minute")["flows"])
    usual = float(minutes[(minutes.index >= begin) & (minutes.index + 60 <= end)].median())
    later = minutes[minutes.index + 60 > end]
    return set(later[later >= w.BUSY * usual].index)


def false_alarms(false, rule, hours, busy, victims):
    x = false[false[f"says_{rule}"]]
    per_address = x.groupby("address")
    worst = [{"address": a, "false_alarms": len(y), "by_flows": int(y["says_flows"].sum()), "by_packets": int(y["says_packets"].sum()),
              "seen_in_calm_period": bool(y["flows_mean"].notna().all()), "median_flows": float(y["flows"].median()),
              "median_packets": float(y["packets"].median())} for a, y in per_address]
    worst.sort(key=lambda c: (-c["false_alarms"], c["address"]))
    in_busy = int((x["start"] // 60 * 60).isin(busy).sum())
    return {"count": len(x), "per_hour": w.ratio(len(x), hours, 2), "count_in_busy_minutes": in_busy, "per_busy_hour": w.ratio(in_busy, len(busy) / 60, 2),
            "addresses": len(worst), "on_addresses_never_seen_in_calm_period": int(x["flows_mean"].isna().sum()),
            "on_attacked_addresses": int(x["address"].isin(victims).sum()), "worst_addresses": worst[:10]}


def score_way(windows, first_flow, first_attack):
    begin, end = int(first_flow // w.SECONDS * w.SECONDS), int(first_attack // w.SECONDS * w.SECONDS)
    flagged, limits = flag_all(windows, begin, end)
    flagged = flagged.cache()
    after, calm = flagged.where(F.col("start") >= end), flagged.where(F.col("start") < end)
    attack = after.where("attack_flows > 0").toPandas()
    false = after.where("attack_flows = 0 AND says_either_one").toPandas()
    floods = w.episodes(attack)
    if len(floods) != len(FLOODS):
        raise SystemExit(f"Expected two floods, found {len(floods)}")
    hours, busy = (windows.agg(F.max("start")).first()[0] + w.SECONDS - end) / 3600, busy_minutes(windows, begin, end)
    victims = sorted(set(attack["address"]))
    says = [F.sum(F.col(f"says_{r}").cast("int")) for r in RULES]
    levels = attack.drop_duplicates("address").set_index("address")
    known = lambda x: None if x != x else round(float(x), 2)
    out = {"calm_windows": (end - begin) // w.SECONDS, "limits": {k: round(float(v), 3) for k, v in limits.items()},
           "scored_hours": round(hours, 3), "busy_hours": round(len(busy) / 60, 3),
           "alerts_inside_the_calm_period_itself": dict(zip(RULES, [int(n or 0) for n in calm.agg(*says).first()])),
           "attacked_addresses": {a: {f"{q}_{s}": known(levels.loc[a, f"{q}_{s}"]) for q in ("flows", "packets") for s in ("mean", "std")} for a in victims},
           "floods": {name: {"first_attack_flow": w.clock(x["first_attack"].min()), "attack_flows": int(x["attack_flows"].sum()),
                             "attack_packets": int(x["attack_packets"].sum()), "flows_per_attack_window": spread(x["flows"]),
                             "packets_per_attack_window": spread(x["packets"]), **{r: judge_flood(x, r) for r in RULES}} for name, x in zip(FLOODS, floods)},
           "false_alarms": {r: false_alarms(false, r, hours, busy, victims) for r in RULES}}
    f, p = false["says_flows"], false["says_packets"]
    out["false_alarms"]["either_one"]["made_of"] = {"flows_only": int((f & ~p).sum()), "packets_only": int((p & ~f).sum()), "both": int((f & p).sum())}
    flagged.unpersist()
    return out


def on_own_addresses(windows, first_flow, first_attack, own=OWN):
    """False alarms of the packet rule, and how many of them are on addresses that start with own."""
    begin, end = int(first_flow // w.SECONDS * w.SECONDS), int(first_attack // w.SECONDS * w.SECONDS)
    false = flag_all(windows, begin, end)[0].where((F.col("start") >= end) & (F.col("attack_flows") == 0) & F.col("says_packets"))
    count, inside, addresses = false.agg(F.count("*"), F.sum(F.col("address").startswith(own).cast("int")),
                                         F.countDistinct(F.when(F.col("address").startswith(own), F.col("address")))).first()
    return {"false_alarms": count, "on_own_addresses": int(inside or 0), "own_addresses_flagged": addresses}


def check_t15(way_a, t15):
    """Flows alone, dated by their start, is T15's rule and must give T15's numbers."""
    floods, alarms = [way_a["floods"][n] for n in FLOODS], way_a["false_alarms"]["flows"]
    found = {"limit": way_a["limits"]["flows"], "calm_windows": way_a["calm_windows"], "false_alarms": alarms["count"], "per_hour": alarms["per_hour"],
             "per_busy_hour": alarms["per_busy_hour"], "by_address": [[a["address"], a["false_alarms"]] for a in alarms["worst_addresses"]],
             "windows": [f["flows"]["windows"] for f in floods], "caught": [f["flows"]["caught"] for f in floods],
             "attack_flows": [f["attack_flows"] for f in floods], "wait": [f["flows"]["seconds_from_first_attack_flow_to_first_alert"] for f in floods]}
    old = t15["false_alarms"]
    wanted = {"limit": t15["baseline"]["percentile_limit"], "calm_windows": t15["baseline"]["calm_windows"], "false_alarms": old["count"],
              "per_hour": old["per_hour"], "per_busy_hour": old["per_busy_hour"], "by_address": [[a["address"], a["false_alarms"]] for a in old["worst_addresses"]],
              "windows": [e["attack_windows"] for e in t15["episodes"]], "caught": [e["attack_windows_caught"] for e in t15["episodes"]],
              "attack_flows": [e["attack_flows"] for e in t15["episodes"]], "wait": [e["seconds_to_first_alert"] for e in t15["episodes"]]}
    if found != wanted:
        raise SystemExit(f"Flows alone, way A, is not T15:\n{found}\n{wanted}")
    return wanted


def condition(way, t15_alarms):
    """The chat's condition for considering "either one" for the live page, fixed before the run."""
    udp, alarms = way["floods"]["udp_flood"]["either_one"], way["false_alarms"]["either_one"]["count"]
    half, few = 2 * udp["caught"] >= udp["windows"], alarms <= 2 * t15_alarms
    return {"at_least_half_of_the_udp_flood": half, f"at_most_{2 * t15_alarms}_false_alarms": few, "met": half and few}


def comparison(ways, folder="docs/results"):
    """Which method catches which attack. Every number of the flow models comes from an existing report; a cell without one stays empty."""
    def load(name):
        with open(os.path.join(folder, name)) as f:
            return json.load(f)
    t23, t26, t15 = load("detector_final.json"), load("local_cutoff.json")["days"]["20-02"], load("watch_crowd.json")["days"]
    reflection = ("portmap", "netbios", "ldap", "mssql")
    rows = {}
    for model in ("logistic_regression", "random_forest", "xgboost", "winner"):
        ours, theirs = t23["summary"]["unseen_day"][model], t26["models"][model]["old"]
        benign = t23["winner"]["unseen_day"]["42"]
        rows[model] = {"counts": "flows, at the cut-off the model was trained with, median of 5 seeds",
                       "03-11": {**{a: ours["median_recall_by_attack"][a] for a in reflection},
                                 "false_alarms": f"{ours['fp']['median']:,} of {benign['fp'] + benign['tn']:,} benign flows"},
                       "20-02": {"http_flood": theirs["median_recall_by_attack"]["loichttp"], "udp_flood": None,
                                 "false_alarms": f"{theirs['fp']['median']:,} of {t26['test']['by_type']['benign']:,} benign flows"}}
    for way, found in ways.items():
        for rule in RULES:
            rows[f"counting_{rule}_{way}"] = {"counts": "10-second windows of the attacked address", "03-11": None,
                "20-02": {**{f: [found["floods"][f][rule]["caught"], found["floods"][f][rule]["windows"]] for f in FLOODS},
                          "false_alarms": f"{found['false_alarms'][rule]['count']} address-windows in {found['scored_hours']} hours"}}
    return {"rows": rows, "sources": {"flow models, 03-11": "detector_final.json", "flow models, 20-02": "local_cutoff.json, old cut-off", "counting": "this report"},
            "empty_cells": {"counting on 03-11": f"not scored, calm period of {t15['03-11']['calm_seconds']} seconds",
                            "flow models on the UDP flood": "no report separates it; the labels call it LOIC-HTTP too, so a few of its flows are in the HTTP column"}}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", default=w.DAYS[DAY])
    ap.add_argument("--report", default="docs/results/watch_packets.json")
    ap.add_argument("--driver-memory", default="3g")
    ap.add_argument("--own-addresses", action="store_true", help="only add the diagnosis made after scoring")
    args = ap.parse_args()
    with open(T15) as f:
        t15 = json.load(f)["days"][DAY]
    spark = (SparkSession.builder.appName("watch_packets").master("local[*]").config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "16").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    flows = read_flows(spark, args.raw).cache()
    r, ways = facts(flows), {}
    if args.own_addresses:
        with open(args.report) as f:
            report = json.load(f)
        found = {way: on_own_addresses(count_windows(flows, way).cache(), r["first"], r["first_attack"]) for way in WAYS}
        for way, x in found.items():
            if x["false_alarms"] != report["ways"][way]["false_alarms"]["packets"]["count"]:
                raise SystemExit(f"Way {way}: {x['false_alarms']} false alarms, not the report's number")
        report["own_addresses"] = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(),
                                   "status": "a diagnosis made after scoring", "own": OWN + "x.x", "ways": found}
        with open(args.report, "w") as f:
            json.dump(report, f, indent=1)
            f.write("\n")
        print(json.dumps(report["own_addresses"], indent=1))
        spark.stop()
        return
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(), "seed": None, "day": DAY, "status": STATUS,
              "flows": r["flows"], "attack_flows": r["attack_flows"]}
    for way in WAYS:
        windows = count_windows(flows, way).cache()
        ways[way] = score_way(windows, r["first"], r["first_attack"])
        windows.unpersist()
        if way == "A":
            report["same_as_t15"] = check_t15(ways["A"], t15)
            print("Flows alone, way A: the same as T15", flush=True)
        elif [ways[way]["floods"][f]["attack_flows"] for f in FLOODS] != report["same_as_t15"]["attack_flows"]:
            raise SystemExit("Way B splits the attack flows differently between the floods")
        ways[way]["condition_for_the_live_page"] = condition(ways[way], t15["false_alarms"]["count"])
    report.update(ways=ways, comparison=comparison(ways))
    os.makedirs(os.path.dirname(args.report), exist_ok=True)
    with open(args.report, "w") as f:
        json.dump(report, f, indent=1)
        f.write("\n")
    print(json.dumps(report, indent=1))
    print(f"Saved {args.report}")
    spark.stop()


if __name__ == "__main__":
    main()
