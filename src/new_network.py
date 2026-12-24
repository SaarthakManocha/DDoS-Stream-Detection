"""T12: do models trained on CICDDoS2019 work on another network, CSE-CIC-IDS2018?

Run after prepare_data.py and prepare_ids2018.py:
docker compose run --rm spark python src/new_network.py

Trains on all of 01-12 with the settings of train.py and tests on two days of the other network,
separately. Nothing from the other network is used for training, for filling gaps or for tuning.
fwd_header_length_1 does not exist there and is a copy of fwd_header_length, so it is left out and
the models are trained again. 03-11 is scored too, to show whether leaving it out changed anything.
"""
import argparse
import datetime
import json
import os
import sys
from importlib.metadata import version

from pyspark.sql import SparkSession

from cutoffs import MODELS, diagnose, scored
from train import (NOT_FEATURES, PORTS, add_weights, classifiers, pipeline, ratio, score, show,
                   tree_rule)

DUPLICATE = "fwd_header_length_1"
RATES = (0.001, 0.01)


def results(rows, name):
    """The report of train.evaluate, from a pandas frame of predictions at the 0.5 cut-off.
    "attack" may hold finer groups than attack types."""
    attack, benign = rows[rows["is_attack"] == 1], rows[rows["is_attack"] == 0]
    tp, fp = int(attack[f"{name}_says"].sum()), int(benign[f"{name}_says"].sum())
    result = score(tp, fp, len(benign) - fp, len(attack) - tp)
    groups = attack.groupby("attack")[f"{name}_says"]
    result["test_rows_by_attack"] = {a: int(n) for a, n in groups.count().items()}
    result["recall_by_attack"] = {a: ratio(int(g.sum()), len(g)) for a, g in groups}
    return result


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--train", default="data/processed/day=01-12")
    ap.add_argument("--tests", nargs="+", default=["data/processed/day=03-11", "data/processed_ids2018/day=20-02",
                                                   "data/processed_ids2018/day=21-02"])
    ap.add_argument("--models", default="data/models/new_network")
    ap.add_argument("--report", default="docs/results/new_network.json")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--driver-memory", default="4g")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("new_network").master("local[*]")
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.shuffle.partitions", "16")
             .config("spark.sql.execution.arrow.pyspark.enabled", "true").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    train = spark.read.parquet(args.train)
    tests = {path.rsplit("=", 1)[-1]: spark.read.parquet(path) for path in args.tests}
    features = [c for c in train.columns if c not in NOT_FEATURES | PORTS | {DUPLICATE}]
    for day, test in tests.items():
        missing = [c for c in features if c not in test.columns]
        if missing:
            raise SystemExit(f"{day} lacks {missing}")
    train, n_train = add_weights(train.select(*features, "attack", "is_attack"))
    train.cache()

    names = []
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(),
              "seed": args.seed, "xgboost_version": version("xgboost-cpu"), "trained_on": args.train,
              "train_attack": n_train[1], "train_benign": n_train[0], "features": features, "tests": {}}
    for name, classifier in classifiers(args.seed).items():
        cols = ["min_packet_length"] if name == "packet_size_rule" else features
        if not set(cols) <= set(features):
            continue  # the made-up test rows have no such column
        model = pipeline(cols, classifier).fit(train)
        model.write().overwrite().save(os.path.join(args.models, name))
        if name == "packet_size_rule":
            report["packet_size_rule"] = tree_rule(model.stages[-1], cols)
        names.append(name)
    train.unpersist()

    for day, test in tests.items():
        rows = scored(args.models, test.select(*features, "attack", "is_attack"), names, ["attack"])
        attacks = int(rows["is_attack"].sum())
        out = {"at_0.5": {"always_attack": score(attacks, len(rows) - attacks, 0, 0)}}
        print(f"\n===== Test day {day}: {attacks:,} attack, {len(rows) - attacks:,} benign =====")
        show("always_attack", out["at_0.5"]["always_attack"])
        for name in names:
            out["at_0.5"][name] = results(rows, name)
            show(name, out["at_0.5"][name])
        out["diagnosis_cut_offs_read_off_this_test_day"] = {
            n: diagnose(rows, n, RATES) for n in names if n in MODELS}
        print("\nDiagnosis only, cut-offs read off this test day:")
        for name, d in out["diagnosis_cut_offs_read_off_this_test_day"].items():
            print(f"  {name}: AUC {d['auc']} | " + " | ".join(
                f"FPR <= {r}: recall {v['attack_recall']}" for r, v in d["at_fpr_of_at_most"].items()))
        # Where the scores sit shows how a model fails: sure and wrong, or close to 0.5.
        out["score_quartiles"] = {n: {a: [round(float(q), 4) for q in g.quantile([.25, .5, .75])]
                                      for a, g in rows.groupby("attack")[f"{n}_score"]}
                                  for n in names if n in MODELS}
        report["tests"][day] = out

    os.makedirs(os.path.dirname(args.report), exist_ok=True)
    with open(args.report, "w") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    print(f"\nPrecision and F1 depend on the sampling. Saved {args.report}")
    spark.stop()


if __name__ == "__main__":
    main()
