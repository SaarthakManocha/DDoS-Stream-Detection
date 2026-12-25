"""T17 diagnosis, made after the scores were seen: what does Destination Port change for the tree models?

Run after paper_models.py: docker compose run --rm spark python src/explain_port.py
Counts benign test flows and false alarms by range of destination port, for the saved models with and without
the port, beside the share of attack and benign training flows in each range. Trains and tunes nothing.
"""
import argparse
import datetime
import json
import os
import sys

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F

from paper_models import PORT
from train import ratio, split_by_time

RANGES = {"0 to 1023": (0, 1023), "1024 to 49151": (1024, 49151), "49152 to 65535": (49152, 65535)}


def port_range():
    pick = F.lit(None).cast("string")
    for name, (low, high) in RANGES.items():
        pick = F.when(F.col(PORT).between(low, high), name).otherwise(pick)
    return pick


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/processed")
    ap.add_argument("--models", default="data/models/paper")
    ap.add_argument("--report", default="docs/results/paper_models_port.json")
    args = ap.parse_args()
    spark = (SparkSession.builder.appName("explain_port").master("local[*]")
             .config("spark.driver.memory", "4g").config("spark.sql.shuffle.partitions", "16").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    first, second = [spark.read.parquet(os.path.join(args.data, f"day={d}")).withColumn("ports", port_range())
                     for d in ("01-12", "03-11")]
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(), "runs": {}}
    for run, (train, test) in {"same_day": split_by_time(first, 0.7), "unseen_day": (first, second)}.items():
        table = {r: {} for r in RANGES}
        for r in train.groupBy("ports").agg(F.sum(F.col("is_attack")).alias("a"), F.count("*").alias("n")).collect():
            table[r["ports"]].update(train_attack=r["a"], train_benign=r["n"] - r["a"],
                                     benign_share_of_training_range=ratio(r["n"] - r["a"], r["n"]))
        totals = [sum(t[k] for t in table.values()) for k in ("train_attack", "train_benign")]
        for t in table.values():  # the models train on weighted rows: both classes have the same total weight
            attack, normal = t["train_attack"] / totals[0], t["train_benign"] / totals[1]
            t["weighted_attack_share_of_training_range"] = ratio(attack, attack + normal)
        benign = test.where("is_attack = 0").cache()
        for r in benign.groupBy("ports").count().collect():
            table[r["ports"]]["test_benign"] = r["count"]
        ports_seen = train.where("is_attack = 0").select(PORT).distinct().withColumn("seen", F.lit(1))
        new_port = benign.join(ports_seen, PORT, "left_anti").groupBy("ports").count().collect()
        for t in table.values():
            t["test_benign_port_never_benign_in_training"] = 0
        for r in new_port:
            table[r["ports"]]["test_benign_port_never_benign_in_training"] = r["count"]
        unseen = sum(r["count"] for r in new_port)
        top = {"control_all_benign_test_flows": {"port_never_benign_in_training": unseen, "flows": benign.count()}}
        for model in ("xgboost", "random_forest"):
            for suffix, label in (("", "with_port"), ("_no_port", "without_port")):
                wrong = (PipelineModel.load(os.path.join(args.models, run + suffix, model)).transform(benign)
                         .where("prediction = 1").select(PORT, "ports", "protocol").cache())
                key = f"{model}_false_alarms_{label}"
                counts = {r["ports"]: r["count"] for r in wrong.groupBy("ports").count().collect()}
                for name in RANGES:
                    table[name][key] = counts.get(name, 0)
                top[key] = {"port_never_benign_in_training": wrong.join(ports_seen, PORT, "left_anti").count(),
                            "most_common_ports": {int(r[PORT]): r["count"] for r in wrong.groupBy(PORT).count()
                                                  .orderBy(F.desc("count"), PORT).limit(5).collect()}}
        report["runs"][run] = {"by_port_range": table, "false_alarms": top}
        print(run, json.dumps(report["runs"][run], indent=1), flush=True)
    with open(args.report, "w") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    spark.stop()


if __name__ == "__main__":
    main()
