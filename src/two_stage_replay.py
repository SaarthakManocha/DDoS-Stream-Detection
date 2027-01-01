"""T30, live version, steps 1 and 3: take two stretches of 20-02 out of the raw file, then replay one into Kafka at the times it was recorded.

Run: docker compose run --rm --no-deps spark python src/two_stage_replay.py --prepare      (once)
     docker compose run --rm spark python src/two_stage_replay.py --flood http             (after src/two_stage_live.py says READY)
--start and --end replay only a part of the stretch, for the demo. Both must lie on the edge of a 10-second window.
Each flow is sent at its end, as way B dates it: a flow's packet count is not known before. This sends rows from a file to the local broker.
It creates no network attack traffic. The messages carry no label. Recorded start times are whole seconds.
"""
import argparse
import json
import os

import pandas as pd

import two_stage as t
from prepare_alert import seconds

FOLDER, TOPIC, DAY = "data/two_stage_live", "two_stage", "20-02"
STRETCHES = {"http": ("10:10", "10:20"), "udp": ("13:10", "13:20")}


def stretch(flood):
    return tuple(seconds(x) for x in STRETCHES[flood])


def piece(flood, start=None, end=None, window=10):
    """The stretch, or a part of it. Whole windows only, or the first and the last one would be counted wrong."""
    begin, finish = stretch(flood)
    start, end = seconds(start) if start else begin, seconds(end) if end else finish
    if not begin <= start < end <= finish or start % window or end % window:
        raise SystemExit(f"--start and --end must lie within {STRETCHES[flood][0]} to {STRETCHES[flood][1]}, on full {window} seconds")
    return start, end


def prepare():
    """Also saves the calm part of the offline table, from which the live detector learns, so that it never holds later traffic."""
    from pyspark.sql import functions as F
    targets, _, periods = t.load(DAY)
    os.makedirs(FOLDER, exist_ok=True)
    t.part(targets, *periods["calm"]).to_parquet(f"{FOLDER}/calm.parquet")
    spark = t.session()
    flows = t.read_2018(spark)
    for flood, (start, end) in ((f, stretch(f)) for f in STRETCHES):
        os.makedirs(f"{FOLDER}/{flood}", exist_ok=True)
        here = flows.where((F.col("time") >= start) & (F.col("time") < end)).toPandas()
        here["micros"] = (here["time"] * 1e6).round().astype("int64")
        here = here.sort_values(["micros", "address", "source"], kind="stable").reset_index(drop=True)
        attack = here[here["attack"] != "benign"]
        here[["micros", "address", "source", "packets"]].to_parquet(f"{FOLDER}/{flood}/flows.parquet")
        with open(f"{FOLDER}/{flood}/facts.json", "w") as f:  # by label, only to judge the alert
            json.dump({"calm": periods["calm"], "first_attack_start": float(attack["started"].min()), "first_attack_end": float(attack["time"].min()),
                       "flows": len(here), "attack_flows": len(attack)}, f)
        print(f"{flood}: {len(here):,} flows end between {STRETCHES[flood][0]} and {STRETCHES[flood][1]}, {len(attack):,} of them attack")
    spark.stop()


def message(micros, address, source, packets):
    return json.dumps({"time": int(micros), "address": address, "source": source, "packets": float(packets)})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--prepare", action="store_true")
    ap.add_argument("--flood", choices=list(STRETCHES), default="http")
    ap.add_argument("--broker", default="kafka:9092")
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--start", help="such as 13:13:30; default: the whole stretch")
    ap.add_argument("--end")
    ap.add_argument("--speed", type=float, default=1, help="1 is real speed")
    ap.add_argument("--go-file", help="load everything, then wait until this file exists")
    args = ap.parse_args()
    if args.prepare:
        return prepare()
    from replay_crowd import send
    args.folder = f"{FOLDER}/{args.flood}"
    start, end = piece(args.flood, args.start, args.end)
    flows = pd.read_parquet(f"{args.folder}/flows.parquet")
    flows = flows[(flows["micros"] >= start * 1_000_000) & (flows["micros"] < end * 1_000_000)].reset_index(drop=True)
    due = (flows["micros"] / 1e6 - start) / args.speed
    values = [message(*x) for x in flows[["micros", "address", "source", "packets"]].itertuples(index=False)]
    send(args, start, end, due, values, message((end + 3600) * 1_000_000, "end of replay", "none", 0))


if __name__ == "__main__":
    main()
