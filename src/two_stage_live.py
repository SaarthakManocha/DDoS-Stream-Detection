"""T30, live version, step 2: the two-stage detector on Kafka and Spark, with a live page. No model.

Run: docker compose up -d --wait kafka
     docker compose run --rm --no-deps spark python src/two_stage_replay.py --prepare      (once)
     docker compose run --rm -p 127.0.0.1:8050:8050 spark python src/two_stage_live.py --flood http
Live page: http://localhost:8050. Start src/two_stage_replay.py --flood http when this prints READY; one replay per start.

Spark counts flows and packets per window, target and source. Limits, alerts and sources come from the functions of src/two_stage.py, the same ones
as in the offline runs. Spark gives a window out once data has passed its end by --watermark seconds, so an alert comes at least that much after
the window closes. At the end everything is compared with the offline tables of 20-02, which were made before this script existed.
Every response is simulated: nothing is blocked.
"""
import argparse
import datetime
import json
import os
import statistics
import sys
import tempfile
import threading
import time

import pandas as pd

import two_stage as t
from two_stage_replay import DAY, FOLDER, STRETCHES, TOPIC

SECONDS, LISTED, LASTS = t.SETUP[DAY]["seconds"], 8, 60
PAGE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "two_stage_live.html")
PAIR = ["start", "address", "source", "flows", "packets"]


def clock(seconds):
    return datetime.datetime.fromtimestamp(seconds, datetime.timezone.utc).strftime("%H:%M:%S")


def count_windows(flows):
    """The only step that sees single flows. flows: time, address, source, packets."""
    from pyspark.sql import functions as F
    return (flows.groupBy(F.window("time", f"{SECONDS} seconds").alias("w"), "address", "source").agg(F.count("*").alias("flows"), F.sum("packets").alias("packets"))
            .select(F.col("w.start").cast("long").alias("start"), "address", "source", "flows", "packets"))


def decide(pairs, learned, setting):
    """Closed windows, one row per target and source, to targets with their levels and alerts, marked sources, and what stage 2 did per alert."""
    targets = (pairs.groupby(["start", "address"]).agg(flows=("flows", "sum"), packets=("packets", "sum"), sources=("source", "size"))
               .reset_index().sort_values(["start", "address"]).reset_index(drop=True))
    relative = t.relatives(targets, learned)
    alert = t.alerts(targets, relative, learned, setting)
    for x in setting["signals"]:
        targets[f"times_{x}"] = 2.0 ** relative[x]
    targets["alert"] = alert
    if not alert.any():
        return targets, pairs.iloc[:0][["start", "address", "source"]], None
    marked, happened = t.second_stage(targets, relative, alert, learned, setting, pairs)
    return targets, marked, happened


class Watch:
    """All windows seen so far. The page, the terminal and the report read it."""

    def __init__(self, learned, setting, watermark, facts):
        self.lock = threading.Lock()  # Spark's callback writes while the web server reads
        self.watermark, self.facts = watermark, facts
        self.levels = learned.levels
        self.limits = {x: 2.0 ** v for x, v in learned.limits(setting["margin"]).items() if x in setting["signals"]}
        self.ready, self.replay, self.rows, self.pairs, self.marked, self.delays = False, None, {}, {}, {}, {}
        self.alerts, self.latest = [], None

    def in_counts(self, address, x):
        """What the page shows: the address's own usual level, and the flows or packets above which it raises an alert. The rule compares
        (now + base) / (usual + base) with the limit, base being the network's level; solved for now this is a plain number."""
        usual, base = float(self.levels.usual([address], x)[0]), self.levels.network[x]
        return usual, self.limits[x] * (usual + base) - base

    def replay_clock(self, now):
        """The data time that the replay has reached."""
        r = self.replay
        return r["start"] + (now - r["wall_start"]) * r["speed"]

    def add(self, pairs, targets, marked, happened, now):
        """Add closed windows. Returns the new alerts."""
        with self.lock:
            self.rows.update({(r["start"], r["address"]): r for r in targets.to_dict("records")})
            self.pairs.update({(r["start"], r["address"], r["source"]): (r["flows"], r["packets"]) for r in pairs.to_dict("records")})
            self.latest = max(self.latest or 0, int(targets["start"].max()))
            for start in targets["start"].unique():
                # How long after the end of the window, on the replay's clock, its count was here.
                self.delays.setdefault(int(start), self.replay_clock(now) - int(start) - SECONDS)
            new = []
            for r in ([] if happened is None else happened.sort_values(["start", "address"]).to_dict("records")):
                key = (r["start"], r["address"])
                sources = list(marked.loc[(marked["start"] == key[0]) & (marked["address"] == key[1]), "source"])
                self.marked[key] = {"sources": sources, "needed": r["needed"]}
                new.append({"window": key[0], "address": key[1], "signal": r["signal"], "allowed": r["allowed"], "wall": now, "clock": self.replay_clock(now)})
            self.alerts += new
        return new

    def snapshot(self, now):
        with self.lock:
            out = {"ready": self.ready, "window_seconds": SECONDS, "watermark": self.watermark, "limits": self.limits, "block_seconds": LASTS, "replay": None,
                   "latest": None, "alert": None, "targets": [], "series": [], "focus": None, "signal": "F",
                   "base": {x: self.levels.network[x] for x in self.limits}}
            if self.replay:
                r = self.replay
                out["replay"] = {"start": clock(r["start"]), "end": clock(r["end"]), "speed": r["speed"],
                                 "clock": clock(min(max(self.replay_clock(now), r["start"]), r["end"]))}
            if self.latest is None:
                return out
            latest = sorted((r for (start, _), r in self.rows.items() if start == self.latest), key=lambda r: (-r["alert"], -self.share_of_limit(r), r["address"]))
            out["latest"] = {"from": clock(self.latest), "to": clock(self.latest + SECONDS), "targets": len(latest)}
            out["targets"] = [{"address": r["address"], "flows": r["flows"], "packets": r["packets"], "above": {x: self.in_counts(r["address"], x)[1] for x in self.limits},
                               "alert": r["alert"]} for r in latest[:LISTED]]
            focus = self.alerts[0]["address"] if self.alerts else latest[0]["address"]
            if self.alerts:
                out["alert"] = self.describe(focus)
                out["signal"] = out["alert"]["signal"]
            else:
                out["signal"] = max(self.limits, key=lambda x: latest[0][f"times_{x}"] / self.limits[x])
            first, x = min(start for start, _ in self.rows), out["signal"]
            usual, above = self.in_counts(focus, x)
            now_there = self.rows.get((self.latest, focus))
            out["focus"] = {"address": focus, "usual": usual, "above": above, "now": now_there[t.SIGNALS[x]] if now_there else 0,
                            "alert": bool(now_there and now_there["alert"])}
            out["series"] = [[clock(s), self.rows[s, focus][f"times_{x}"] if (s, focus) in self.rows else None,
                              self.rows[s, focus][t.SIGNALS[x]] if (s, focus) in self.rows else 0] for s in range(first, self.latest + 1, SECONDS)]
        return out

    def share_of_limit(self, r):
        return max(r[f"times_{x}"] / self.limits[x] for x in self.limits)

    def describe(self, address):
        mine = [a for a in self.alerts if a["address"] == address]
        a, newest = mine[0], mine[-1]
        row, stage_2 = self.rows[newest["window"], address], self.marked[newest["window"], address]
        x, attack = next(k for k, v in t.SIGNALS.items() if v == newest["signal"]), self.facts["first_attack_start"]
        traffic = [(s, *self.pairs[newest["window"], address, s]) for s in stage_2["sources"]]
        return {"address": address, "windows": len(mine), "others": sorted({b["address"] for b in self.alerts} - {address}), "signal": x,
                "from": clock(newest["window"]), "to": clock(newest["window"] + SECONDS), "flows": row["flows"], "packets": row["packets"],
                "times": row[f"times_{x}"], "limit": self.limits[x], "usual": newest["allowed"],
                "sources_total": row["sources"], "needed": stage_2["needed"], "too_many": stage_2["needed"] > t.MOST_SOURCES,
                "sources": [{"source": s, "flows": f, "packets": p} for s, f, p in sorted(traffic, key=lambda v: -v[2 if x == "P" else 1])[:LISTED]],
                "raised": clock(a["clock"]), "wall": a["wall"], "first_attack": clock(attack), "seconds_after_first_attack": round(a["clock"] - attack, 1)}


def offline(start, end, setting):
    """The same stretch from the tables of T28: counts per target and per source, alerts, marked sources."""
    targets, _, periods = t.load(DAY)
    learned, here = t.Learned(targets, periods["calm"], SECONDS), t.part(targets, start, end).reset_index(drop=True)
    sources = t.part(pd.read_parquet(os.path.join(t.DATA, DAY, "sources")), start, end)
    relative = t.relatives(here, learned)
    alert = t.alerts(here, relative, learned, setting)
    marked, happened = t.second_stage(here, relative, alert, learned, setting, sources) if alert.any() else (here[:0].assign(source=""), None)
    return {"targets": here.assign(alert=alert), "pairs": sources, "marked": marked, "happened": happened}


def compare(watch, old, start, end):
    """Everything the live run said against the offline run. The replay covers whole windows only."""
    key, new = ["start", "address"], list(watch.rows.values())
    values = lambda rows: {(int(r["start"]), r["address"]): (int(r["flows"]), float(r["packets"]), int(r["sources"])) for r in rows}
    a, b = values(new), values(old["targets"].to_dict("records"))
    pairs = {(int(r["start"]), r["address"], r["source"]): (int(r["flows"]), float(r["packets"])) for r in old["pairs"].to_dict("records")}
    alerts = [{(int(r["start"]), r["address"]) for r in rows if r["alert"]} for rows in (new, old["targets"].to_dict("records"))]
    marked = [{(int(s), a, x) for (s, a), m in watch.marked.items() for x in m["sources"]}, {(int(s), a, x) for s, a, x in old["marked"][[*key, "source"]].itertuples(index=False)}]
    needed = [{k: int(m["needed"]) for k, m in watch.marked.items()},
              {} if old["happened"] is None else {(int(s), a): int(n) for s, a, n in old["happened"][[*key, "needed"]].itertuples(index=False)}]
    live_pairs = {k: (int(f), float(p)) for k, (f, p) in watch.pairs.items()}
    windows = {s for s, _ in b}
    out = {"windows": len(windows), "windows_expected": (end - start) // SECONDS, "targets_and_windows_live": len(a), "targets_and_windows_offline": len(b),
           "only_live": len(a.keys() - b.keys()), "only_offline": len(b.keys() - a.keys()), "different_flows": sum(a[k][0] != b[k][0] for k in a.keys() & b.keys()),
           "different_packets": sum(a[k][1] != b[k][1] for k in a.keys() & b.keys()), "sources_live": len(live_pairs), "sources_offline": len(pairs),
           "same_sources_and_their_counts": live_pairs == pairs, "alerts_live": len(alerts[0]), "alerts_offline": len(alerts[1]), "same_alerts": alerts[0] == alerts[1],
           "marked_live": len(marked[0]), "marked_offline": len(marked[1]), "same_marked_sources": marked[0] == marked[1], "same_number_needed": needed[0] == needed[1],
           "alerts_by_address": pd.Series([x for _, x in alerts[0]], dtype=object).value_counts().to_dict()}
    out["identical"] = bool(a == b and live_pairs == pairs and alerts[0] == alerts[1] and marked[0] == marked[1] and needed[0] == needed[1]
                            and len(windows) == out["windows_expected"])
    return out


def timing(watch, victim):
    """From the first attack flow to the first alert for the victim, and what the time was spent on. Labels are used here only."""
    mine, facts = [a for a in watch.alerts if a["address"] == victim], watch.facts
    if not mine:
        return None
    first, closed = mine[0], mine[0]["window"] + SECONDS
    steps = {"until_the_first_attack_flow_ends": facts["first_attack_end"] - facts["first_attack_start"],
             "until_the_alerted_window_closes": closed - facts["first_attack_end"], "waiting_for_late_flows": watch.watermark,
             "until_spark_has_the_result": first["clock"] - closed - watch.watermark}
    return {"first_attack_flow": clock(facts["first_attack_start"]), "first_alert_window": f"{clock(first['window'])} to {clock(closed)}", "signal": first["signal"],
            "raised_at_replay_clock": clock(first["clock"]), "seconds_from_first_attack_flow_to_alert": round(first["clock"] - facts["first_attack_start"], 2),
            "of_which": {k: round(v, 2) for k, v in steps.items()}}


def summary(watch, progress):
    r, delays = watch.replay, [watch.delays[s] for s in sorted(watch.delays)]
    busy = [p for p in progress if p["numInputRows"]]
    times = [p["durationMs"]["triggerExecution"] / 1000 for p in busy]
    return {"replay": {"from": clock(r["start"]), "to": clock(r["end"]), "speed": r["speed"], "flows_sent": r["flows"], "largest_send_delay_s": r["largest_send_delay"]},
            "flows_counted": int(sum(x["flows"] for x in watch.rows.values())), "first_alert": timing(watch, t.SETUP[DAY]["victim"]) if r["speed"] == 1 else None,
            "window_end_to_result_s": {"median": round(statistics.median(delays), 2), "largest": round(max(delays), 2)},
            "spark": {"batches_with_flows": len(busy), "batch_seconds_median": round(statistics.median(times), 2), "batch_seconds_largest": round(max(times), 2),
                      "flows_dropped_as_late": sum(s["numRowsDroppedByWatermark"] for p in progress for s in p["stateOperators"])}}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--flood", choices=list(STRETCHES), default="http")
    ap.add_argument("--broker", default="kafka:9092")
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--watermark", type=int, default=5, help="seconds of data time a window waits for stragglers")
    ap.add_argument("--trigger", default="1 second")
    ap.add_argument("--wait", type=int, default=600, help="stop if no flow comes for this many seconds after READY")
    ap.add_argument("--idle", type=int, default=30, help="stop this many seconds after the last flow")
    ap.add_argument("--stop-file", help="also stop as soon as this file exists")
    ap.add_argument("--port", type=int, default=8050, help="port of the live page; 0 turns it off")
    ap.add_argument("--report", help="write the comparison with the offline run to this file")
    ap.add_argument("--driver-memory", default="2g")
    args = ap.parse_args()
    from pyspark.sql import SparkSession, functions as F
    import dashboard
    from stream_score import ensure_topic

    folder, setting = f"{FOLDER}/{args.flood}", t.chosen()["setting"]
    try:
        calm = pd.read_parquet(f"{FOLDER}/calm.parquet")
        with open(f"{folder}/facts.json") as f:
            facts = json.load(f)
    except FileNotFoundError as e:
        raise SystemExit(f"{e.filename} is missing; run src/two_stage_replay.py --prepare first")
    learned = t.Learned(calm, facts["calm"], SECONDS)  # sees the calm period only
    replay_file = f"{folder}/replay.json"
    if os.path.exists(replay_file):
        os.remove(replay_file)  # left by an earlier replay
    ensure_topic(args.broker, args.topic)
    watch = Watch(learned, setting, args.watermark, facts)
    if args.port:
        dashboard.serve(watch, args.port, PAGE)

    spark = (SparkSession.builder.appName("two_stage_live").master("local[*]").config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.streaming.numRecentProgressUpdates", "10000")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    flows = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", args.broker).option("subscribe", args.topic)
             .option("startingOffsets", "latest").load()
             .select(F.from_json(F.col("value").cast("string"), "time long, address string, source string, packets double").alias("f"))
             .select(F.expr("timestamp_micros(f.time)").alias("time"), "f.address", "f.source", "f.packets").withWatermark("time", f"{args.watermark} seconds"))

    def report(batch, _):
        # In append mode Spark gives out a window once, with all its rows in one batch.
        pairs = pd.DataFrame([r.asDict() for r in batch.collect()], columns=PAIR)
        if pairs.empty:
            return
        if not watch.replay:
            with open(replay_file) as f:
                watch.replay = json.load(f)
        decided = decide(pairs, learned, setting)
        new = watch.add(pairs, *decided, time.time())
        for start, here in decided[0].groupby("start"):
            top = max(here.to_dict("records"), key=watch.share_of_limit)
            print(f"{clock(start)} | flows {here['flows'].sum():>5} | targets {len(here):>4} | nearest to its limit {top['address']} at {watch.share_of_limit(top):.2f} of it"
                  f" | result {watch.delays[start]:.1f}s after the window", flush=True)
        for a in new:
            m = watch.marked[a["window"], a["address"]]
            print(f"  ALERT {a['address']} by {a['signal']}: {'too many sources, protect the target' if m['needed'] > t.MOST_SOURCES else 'sources ' + ', '.join(m['sources'])}"
                  " (simulated)", flush=True)

    query = (count_windows(flows).writeStream.foreachBatch(report).outputMode("append").option("checkpointLocation", tempfile.mkdtemp())
             .trigger(processingTime=args.trigger).start())
    # "latest" is fixed when the first trigger runs; flows sent before that would be missed.
    while query.isActive and query.lastProgress is None:
        time.sleep(0.5)
    watch.ready = True
    print("READY: start src/two_stage_replay.py now", flush=True)
    last, started = time.time(), False
    while query.isActive and time.time() - last < (args.idle if started else args.wait) \
            and not (args.stop_file and os.path.exists(args.stop_file)):
        if query.lastProgress["numInputRows"]:
            last, started = time.time(), True
        time.sleep(0.5)
    if query.exception():
        raise query.exception()
    progress = [json.loads(json.dumps(p)) for p in query.recentProgress]
    query.stop()
    spark.stop()
    if not watch.rows:
        raise SystemExit("FAIL no complete window arrived")
    with open(replay_file) as f:
        watch.replay = json.load(f)
    if not watch.replay.get("finished"):
        raise SystemExit("FAIL the replay did not finish")
    start, end = watch.replay["start"], watch.replay["end"]  # what was sent, the whole stretch or a part of it
    result = {"status": "development day 20-02, replayed", "flood": args.flood, "seed": None, "watermark_seconds": args.watermark, "trigger": args.trigger,
              "setting": setting, **summary(watch, progress), "compared_with_offline": compare(watch, offline(start, end, setting), start, end)}
    print(json.dumps(result, indent=1))
    if args.report:
        t.save(args.report, result)
    if not result["compared_with_offline"]["identical"] or result["spark"]["flows_dropped_as_late"]:
        raise SystemExit("FAIL the live run differs from the offline run")
    print("SAME as the offline run")


if __name__ == "__main__":
    main()
