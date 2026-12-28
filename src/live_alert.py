"""T16, step 2: count flows per target on the stream and raise the T15 alert on a live page. No model.

Run: docker compose up -d --wait kafka
     docker compose run --rm spark python src/prepare_alert.py          (once)
     docker compose run --rm -p 127.0.0.1:8050:8050 spark python src/live_alert.py
Live page: http://localhost:8050. Start src/replay_crowd.py when this prints READY; one replay per start.

The counting function and the rule are the ones of src/watch_crowd.py. The limit and the calm levels come from
the offline calm period. Spark gives a window out once the watermark has passed its end: it waits --watermark
seconds of data time for stragglers, so every alert comes at least that much after the window closes.
At the end the counts and alerts are compared with the offline run.
"""
import argparse
import datetime
import json
import os
import sys
import tempfile
import threading
import time
from collections import Counter

import pandas as pd
from pyspark.sql import SparkSession, functions as F

import dashboard
from stream_score import ensure_topic
from watch_crowd import SECONDS, SIGMAS, clock, count_windows, flag

LISTED = 8
PAGE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "alert.html")


class Crowd:
    """All windows seen so far. The page, the terminal and the report read it."""

    def __init__(self, limit, missed, watermark):
        self.lock = threading.Lock()  # Spark's callback writes while the web server reads
        self.limit, self.missed, self.watermark = limit, missed, watermark
        self.ready, self.replay = False, None
        self.rows, self.latest, self.alerts, self.delays = {}, None, [], {}

    def replay_clock(self, now):
        """The data time that the replay has reached."""
        r = self.replay
        return r["start"] + (now - r["wall_start"]) * r["speed"]

    def add(self, rows, now):
        """Add closed windows, given as rows of watch_crowd.flag(). Returns the new alerts."""
        new = []
        with self.lock:
            for r in sorted(rows, key=lambda r: (r["start"], r["address"])):
                self.rows[r["start"], r["address"]] = r
                self.latest = max(self.latest or 0, r["start"])
                # How long after the end of the window, on the replay's clock, its count was here.
                self.delays.setdefault(r["start"], self.replay_clock(now) - r["start"] - SECONDS)
                if r["flagged"]:
                    new.append({"address": r["address"], "window": r["start"], "flows": r["flows"], "wall": now,
                                "replay_clock": self.replay_clock(now)})
            self.alerts += new
        return new

    def first_attack(self):
        """By label, for judging the alert only."""
        times = [r["first_attack"] for r in self.rows.values() if r["first_attack"] is not None]
        return min(times) if times else None

    def snapshot(self, now):
        with self.lock:
            out = {"ready": self.ready, "limit": self.limit, "window_seconds": SECONDS, "watermark": self.watermark,
                   "missed": self.missed, "replay": None, "latest": None, "alert": None,
                   "targets": [], "series": [], "focus": None, "own_limit": None, "busy": None, "flows": sum(r["flows"] for r in self.rows.values())}
            if self.replay:
                r = self.replay
                out["replay"] = {"start": clock(r["start"]), "end": clock(r["end"]), "speed": r["speed"],
                                 "clock": clock(min(max(self.replay_clock(now), r["start"]), r["end"]))}
            if self.latest is None:
                return out
            latest = sorted((r for (start, _), r in self.rows.items() if start == self.latest),
                            key=lambda r: (-r["flagged"], -r["flows"], r["address"]))
            out["latest"] = {"from": clock(self.latest), "to": clock(self.latest + SECONDS), "targets": len(latest)}
            out["targets"] = [{"address": r["address"], "flows": r["flows"], "alert": r["flagged"],
                               "calm": r["mean"], "own_limit": r["own_limit"]} for r in latest[:LISTED]]
            focus = self.alerts[0]["address"] if self.alerts else latest[0]["address"]
            out["focus"] = focus
            first = min(start for start, _ in self.rows)
            out["series"] = [[clock(s), self.rows[s, focus]["flows"] if (s, focus) in self.rows else 0]
                             for s in range(first, self.latest + 1, SECONDS)]
            out["own_limit"] = next(r["own_limit"] for (_, address), r in self.rows.items() if address == focus)
            if not self.alerts:  # the chart may cross the network limit without an alert: the page says why
                above = [flows > self.limit for _, flows in out["series"]]
                out["busy"] = "now" if above[-1] else "earlier" if any(above) else None
            if self.alerts:
                a, attack = self.alerts[0], self.first_attack()
                windows = Counter(x["address"] for x in self.alerts)
                out["alert"] = {"windows": windows.pop(a["address"]), "others": windows.most_common(),
                                "address": a["address"], "flows": a["flows"], "from": clock(a["window"]),
                                "to": clock(a["window"] + SECONDS), "replay_clock": clock(a["replay_clock"]),
                                "wall": a["wall"], "first_attack": attack and clock(attack),
                                "seconds_after_first_attack": attack and round(a["replay_clock"] - attack, 1)}
        return out


def compare(live, offline, start, end):
    """live: {(window, address): row}. offline: the table of prepare_alert.py. Whole windows of the replay only."""
    first = -(-start // SECONDS) * SECONDS  # a window that began before the replay is incomplete
    last = end // SECONDS * SECONDS

    def inside(rows):
        return {(int(r["start"]), r["address"]): (int(r["flows"]), int(r["attack_flows"]), bool(r["flagged"]))
                for r in rows if first <= r["start"] < last}
    a, b = inside(live.values()), inside(offline.to_dict("records"))
    alerts = [sorted(k for k, v in side.items() if v[2]) for side in (a, b)]
    return {"windows_compared": len({s for s, _ in b}), "address_windows_live": len(a), "address_windows_offline": len(b),
            "first_window_left_out": first != start,
            "only_live": len(a.keys() - b.keys()), "only_offline": len(b.keys() - a.keys()),
            "different_counts": sum(a[k][:2] != b[k][:2] for k in a.keys() & b.keys()),
            "alerts_live": len(alerts[0]), "alerts_offline": len(alerts[1]), "same_alerts": alerts[0] == alerts[1],
            "first_alert_window_live": alerts[0] and clock(alerts[0][0][0]) or None,
            "first_alert_window_offline": alerts[1] and clock(alerts[1][0][0]) or None,
            "alerted_addresses": sorted({k[1] for k in alerts[0]}),
            "attack_windows": sum(v[1] > 0 for v in b.values()),
            "attack_windows_caught_live": sum(v[1] > 0 and v[2] for v in a.values()),
            "false_alarms_live": sum(v[1] == 0 and v[2] for v in a.values()),
            "identical": a == b}


def summary(crowd, progress):
    """Timing. progress: Spark's own report on every batch."""
    r, delays = crowd.replay, [crowd.delays[s] for s in sorted(crowd.delays)]
    out = {"replay": {"from": clock(r["start"]), "to": clock(r["end"]), "speed": r["speed"], "flows_sent": r["flows"],
                      "largest_send_delay_s": r.get("largest_send_delay")},
           "flows_counted": sum(x["flows"] for x in crowd.rows.values()),
           "window_end_to_result_data_s": {
               "median": round(pd.Series(delays).median(), 2), "largest": round(max(delays), 2),
               "by_window": {clock(s): round(crowd.delays[s], 1) for s in sorted(crowd.delays)}}}
    busy = [p for p in progress if p["numInputRows"]]
    times = pd.Series([p["durationMs"]["triggerExecution"] / 1000 for p in busy])
    out["spark"] = {"batches_with_flows": len(busy), "batch_seconds_median": round(times.median(), 2),
                    "batch_seconds_largest": round(times.max(), 2), "largest_batch_flows": max(p["numInputRows"] for p in busy),
                    "flows_dropped_as_late": sum(s["numRowsDroppedByWatermark"] for p in progress for s in p["stateOperators"])}
    if crowd.alerts:
        a, attack = crowd.alerts[0], crowd.first_attack()
        out["first_alert"] = {
            "address": a["address"], "flows": a["flows"], "limit": crowd.limit,
            "window": f"{clock(a['window'])} to {clock(a['window'] + SECONDS)}",
            "first_attack_flow_data_time": attack and clock(attack),
            "raised_at_replay_clock": clock(a["replay_clock"]),
            "raised_at_wall_clock_utc": clock(a["wall"]),
            "data_seconds_from_first_attack_to_window_end": attack and round(a["window"] + SECONDS - attack, 2)}
        if r["speed"] == 1:  # at another speed this would not be a detection time
            out["first_alert"]["wall_seconds_from_first_attack_to_alert"] = attack and round(a["replay_clock"] - attack, 2)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--broker", default="kafka:9092")
    ap.add_argument("--topic", default="crowd")
    ap.add_argument("--folder", default="data/live_alert")
    ap.add_argument("--watermark", type=int, default=5, help="seconds of data time a window waits for stragglers")
    ap.add_argument("--trigger", default="1 second")
    ap.add_argument("--wait", type=int, default=600)
    ap.add_argument("--idle", type=int, default=60, help="stop this many seconds after the last flow")
    ap.add_argument("--port", type=int, default=8050, help="port of the live page; 0 turns it off")
    ap.add_argument("--report", help="write the comparison with the offline run to this file")
    ap.add_argument("--stop-file", help="also stop as soon as this file exists")
    ap.add_argument("--driver-memory", default="2g")
    args = ap.parse_args()
    try:
        with open(f"{args.folder}/baseline.json") as f:
            base = json.load(f)
        offline = pd.read_parquet(f"{args.folder}/offline.parquet")
    except FileNotFoundError as e:
        raise SystemExit(f"{e.filename} is missing; run src/prepare_alert.py first")
    replay_file = f"{args.folder}/replay.json"
    if os.path.exists(replay_file):
        os.remove(replay_file)  # left by an earlier replay
    ensure_topic(args.broker, args.topic)
    crowd = Crowd(base["limit"], base["missed_flood"], args.watermark)
    if args.port:
        try:
            dashboard.serve(crowd, args.port, PAGE)
        except OSError as e:
            print(f"No live page, counting goes on without it: {e}", flush=True)

    spark = (SparkSession.builder.appName("live_alert").master("local[*]")
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.streaming.numRecentProgressUpdates", "10000")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    per_address = spark.createDataFrame([(a, *x) for a, x in base["addresses"].items()],
                                        "address string, mean double, std double").cache()
    per_address.count()
    flows = (spark.readStream.format("kafka")
             .option("kafka.bootstrap.servers", args.broker).option("subscribe", args.topic)
             .option("startingOffsets", "latest").load()
             .select(F.from_json(F.col("value").cast("string"), "time long, address string, is_attack int").alias("f"))
             .select(F.col("f.time").cast("timestamp").alias("time"), "f.address", "f.is_attack")
             .withWatermark("time", f"{args.watermark} seconds"))

    def report(batch, _):
        rows = [r.asDict() for r in flag(batch, per_address, crowd.limit)
                .withColumn("own_limit", F.col("mean") + SIGMAS * F.col("std")).collect()]
        if not rows:
            return
        if not crowd.replay:
            with open(replay_file) as f:
                crowd.replay = json.load(f)
        alerts = crowd.add(rows, time.time())
        for start in sorted({r["start"] for r in rows}):
            here = [r for r in rows if r["start"] == start]
            top = max(here, key=lambda r: r["flows"])
            print(f"{clock(start)} | flows {sum(r['flows'] for r in here):>5} | targets {len(here):>4} | busiest "
                  f"{top['address']} {top['flows']} | result {crowd.delays[start]:.1f}s after the window", flush=True)
        for a in alerts:
            print(f"  ALERT {a['address']}: {a['flows']} flows in {SECONDS}s, limit {crowd.limit:.0f}", flush=True)

    query = (count_windows(flows).writeStream.foreachBatch(report).outputMode("append")
             .option("checkpointLocation", tempfile.mkdtemp())
             .trigger(processingTime=args.trigger).start())
    # "latest" is fixed when the first trigger runs; flows sent before that would be missed.
    while query.isActive and query.lastProgress is None:
        time.sleep(0.5)
    crowd.ready = True
    print("READY: start src/replay_crowd.py now", flush=True)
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
    if not crowd.rows:
        raise SystemExit("FAIL no complete window arrived")
    with open(replay_file) as f:
        crowd.replay = json.load(f)
    if not crowd.replay.get("finished"):
        raise SystemExit("FAIL the replay did not finish")
    result = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(), "seed": None,
              "watermark_seconds": args.watermark, "trigger": args.trigger, **summary(crowd, progress),
              "compared_with_offline": compare(crowd.rows, offline, crowd.replay["start"], crowd.replay["end"])}
    print(json.dumps(result, indent=1))
    if args.report:
        with open(args.report, "w") as f:
            json.dump(result, f, indent=2)
            f.write("\n")
        print(f"Saved {args.report}")
    if not result["compared_with_offline"]["identical"]:
        raise SystemExit("The live counts or alerts differ from the offline run")


if __name__ == "__main__":
    main()
