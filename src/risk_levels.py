"""T21, step 2: class and risk of all 03-11 flows in one batch, and the batch scores of the 20,000 flows for the live replay.

Run after src/train_types.py: docker compose run --rm spark python src/risk_levels.py

The clock of the "10 flagged flows in 10 seconds" is the recorded time here. Attack flows are a sample of the real ones, so their real rate
was higher. Order: recorded time, then flow ID, so that a repeat gives the same answer.
"""
import argparse
import datetime
import json
import os
import sys

from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

from respond import FLAGGED, PROTECTED, Response, by_type, summary
from train_types import DETECTOR, add_scores, load, spark_session

ATTACKER = "172.16.0.5"  # docs/results/attack_addresses.json


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/processed")
    ap.add_argument("--sample", default="data/with_without/sample", help="the 20,000 flows with IDs made for T20")
    ap.add_argument("--detector", default=DETECTOR)
    ap.add_argument("--response", default="data/models/response")
    ap.add_argument("--out", default="data/response")
    ap.add_argument("--report", default="docs/results/risk_levels.json")
    args = ap.parse_args()
    spark = spark_session("risk_levels")
    detector, (type_model, types, cutoff) = PipelineModel.load(args.detector), load(args.response)
    keep = ["source_ip", "attack", "is_attack", "attack_probability", "type_index", "type_probability"]

    day = spark.read.parquet(os.path.join(args.data, "day=03-11"))
    ends = day.agg(*[F.sum(F.expr(e).cast("long")).alias(n) for n, e in {
        "attack_flows": "is_attack = 1",
        "with_the_attacker_at_one_end": f"is_attack = 1 AND '{ATTACKER}' IN (source_ip, destination_ip)",
        "benign_with_the_attacker_at_one_end": f"is_attack = 0 AND '{ATTACKER}' IN (source_ip, destination_ip)"}.items()]).first().asDict()
    scored = (add_scores(day, detector, type_model)
              .select(*keep, F.to_timestamp("timestamp").cast("double").alias("at")).orderBy("timestamp", "flow_id", "attack_probability"))
    engine, rows = Response(cutoff), []
    for i, r in enumerate(scored.toLocalIterator()):
        r = r.asDict()
        rows.append({**r, "type": types[r["type_index"]], **engine.decide(i, r["source_ip"], r["at"], r["attack_probability"], r["type_probability"])})
    said = [(r["is_attack"], r["attack_probability"] >= FLAGGED) for r in rows]
    protected = [r for r in rows if r["protected"]]
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(), "cutoff": cutoff,
              "protected": PROTECTED, "one_attacker_address": {"address": ATTACKER, **ends},
              "sources": {"protected_benign_flows": sum(not r["is_attack"] for r in protected),
                          "protected_attack_flows": sum(r["is_attack"] for r in protected),
                          "benign_flows": sum(not r["is_attack"] for r in rows)},
              "detector": {"false_alarms": said.count((0, True)), "missed_attacks": said.count((1, False)),
                           "probability_exactly_at_threshold": sum(r["attack_probability"] == FLAGGED for r in rows)},
              "by_type": by_type(rows), **summary(rows)}
    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(args.out, "sample_scores.jsonl"), "w") as f:
        for r in add_scores(spark.read.parquet(args.sample), detector, type_model).select("replay_id", *keep).collect():
            f.write(json.dumps({**r.asDict(), "type": types[r["type_index"]]}) + "\n")
    spark.stop()
    with open(args.report, "w") as f:
        json.dump(report, f, indent=1)
        f.write("\n")
    print(json.dumps(report, indent=1))


if __name__ == "__main__":
    main()
